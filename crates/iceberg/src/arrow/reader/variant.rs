// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Reading shredded Variant columns.
//!
//! The Iceberg spec leaves Variant shredding to the file format: a Parquet Variant group is
//! `metadata` plus a binary `value` and/or a `typed_value` holding parts of the value as typed
//! Parquet columns ([Parquet Variant Shredding]). Iceberg readers return the reconstructed
//! Variant, so after decoding every shredded variant is folded back into the unshredded
//! `{metadata, value}` storage that [`schema_to_arrow_schema`] produces, matching Java's
//! `ParquetVariantReaders`.
//!
//! [Parquet Variant Shredding]: https://github.com/apache/parquet-format/blob/master/VariantShredding.md
//! [`schema_to_arrow_schema`]: crate::arrow::schema_to_arrow_schema

use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;

use arrow_array::builder::BinaryBuilder;
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, RecordBatch,
    RecordBatchOptions, StructArray,
};
use arrow_cast::cast;
use arrow_schema::extension::ExtensionType;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema as ArrowSchema};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::basic::{ConvertedType, LogicalType, TimeUnit, Type as PhysicalType};
use parquet::schema::types::{SchemaDescriptor, Type as ParquetType};
use parquet::variant::{VariantArray, unshred_variant};

use crate::arrow::schema::VariantExtensionType;
use crate::error::Result;
use crate::spec::{Schema, SchemaRef, Type};
use crate::{Error, ErrorKind};

const METADATA: &str = "metadata";
const VALUE: &str = "value";
const TYPED_VALUE: &str = "typed_value";

/// The encoding of a Variant null: a primitive header with type id 0 (`null`).
const VARIANT_NULL: [u8; 1] = [0];

/// Folds shredded Variant columns of decoded record batches back into unshredded storage.
pub(super) struct VariantUnshredder {
    schema: SchemaRef,
    /// Whether the batches of this file carry any shredded variant; resolved from the first
    /// batch, as every batch of a file shares one schema.
    has_shredded_variant: Option<bool>,
}

impl VariantUnshredder {
    /// Returns `None` when the schema has no Variant field, so reads without variants skip
    /// the per-batch check entirely.
    pub(super) fn try_new(schema: SchemaRef) -> Option<Self> {
        schema
            .as_struct()
            .fields()
            .iter()
            .any(|field| type_contains_variant(&field.field_type))
            .then_some(Self {
                schema,
                has_shredded_variant: None,
            })
    }

    pub(super) fn unshred(&mut self, batch: RecordBatch) -> Result<RecordBatch> {
        let schema = batch.schema();
        let has_shredded_variant = match self.has_shredded_variant {
            Some(has_shredded_variant) => has_shredded_variant,
            None => {
                let has_shredded_variant = schema
                    .fields()
                    .iter()
                    .any(|field| self.contains_shredded_variant(field));
                self.has_shredded_variant = Some(has_shredded_variant);
                has_shredded_variant
            }
        };
        if !has_shredded_variant {
            return Ok(batch);
        }

        let mut fields = Vec::with_capacity(schema.fields().len());
        let mut columns = Vec::with_capacity(batch.num_columns());
        for (field, column) in schema.fields().iter().zip(batch.columns()) {
            match self.unshred_field(field, column)? {
                Some((field, column)) => {
                    fields.push(field);
                    columns.push(column);
                }
                None => {
                    fields.push(Arc::clone(field));
                    columns.push(Arc::clone(column));
                }
            }
        }

        let schema = Arc::new(ArrowSchema::new_with_metadata(
            fields,
            schema.metadata().clone(),
        ));
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(
            schema, columns, &options,
        )?)
    }

    /// A field is a variant when its field id resolves to an Iceberg Variant, mirroring Java's
    /// `TypeWithSchemaVisitor`. The `arrow.parquet.variant` extension type, which the Parquet
    /// reader derives from the VARIANT logical type, identifies variants without a field id.
    fn is_variant(&self, field: &Field) -> bool {
        let field_id = field
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .and_then(|field_id| i32::from_str(field_id).ok());
        match field_id.and_then(|field_id| self.schema.field_by_id(field_id)) {
            Some(iceberg_field) => matches!(iceberg_field.field_type.as_ref(), Type::Variant(_)),
            None => field.extension_type_name() == Some(VariantExtensionType::NAME),
        }
    }

    fn contains_shredded_variant(&self, field: &Field) -> bool {
        if self.is_variant(field) {
            return matches!(
                field.data_type(),
                DataType::Struct(fields) if fields.find(TYPED_VALUE).is_some()
            );
        }
        match field.data_type() {
            DataType::Struct(fields) => fields
                .iter()
                .any(|field| self.contains_shredded_variant(field)),
            DataType::List(element)
            | DataType::LargeList(element)
            | DataType::FixedSizeList(element, _)
            | DataType::Map(element, _) => self.contains_shredded_variant(element),
            _ => false,
        }
    }

    /// Returns the rewritten field and column, or `None` when nothing under `field` is shredded.
    fn unshred_field(
        &self,
        field: &FieldRef,
        array: &ArrayRef,
    ) -> Result<Option<(FieldRef, ArrayRef)>> {
        if self.is_variant(field) {
            return unshred_variant_column(field, array);
        }

        let rewritten = match field.data_type() {
            DataType::Struct(fields) => {
                let array = array.as_struct();
                let mut changed = false;
                let mut new_fields = Vec::with_capacity(fields.len());
                let mut new_columns = Vec::with_capacity(fields.len());
                for (child_field, child) in fields.iter().zip(array.columns()) {
                    match self.unshred_field(child_field, child)? {
                        Some((child_field, child)) => {
                            changed = true;
                            new_fields.push(child_field);
                            new_columns.push(child);
                        }
                        None => {
                            new_fields.push(Arc::clone(child_field));
                            new_columns.push(Arc::clone(child));
                        }
                    }
                }
                if !changed {
                    return Ok(None);
                }
                let new_fields = Fields::from(new_fields);
                let array =
                    StructArray::try_new(new_fields.clone(), new_columns, array.nulls().cloned())?;
                (DataType::Struct(new_fields), Arc::new(array) as ArrayRef)
            }
            DataType::List(element) => {
                let array = array.as_list::<i32>();
                let Some((element, values)) = self.unshred_field(element, array.values())? else {
                    return Ok(None);
                };
                let array = ListArray::try_new(
                    Arc::clone(&element),
                    array.offsets().clone(),
                    values,
                    array.nulls().cloned(),
                )?;
                (DataType::List(element), Arc::new(array) as ArrayRef)
            }
            DataType::LargeList(element) => {
                let array = array.as_list::<i64>();
                let Some((element, values)) = self.unshred_field(element, array.values())? else {
                    return Ok(None);
                };
                let array = LargeListArray::try_new(
                    Arc::clone(&element),
                    array.offsets().clone(),
                    values,
                    array.nulls().cloned(),
                )?;
                (DataType::LargeList(element), Arc::new(array) as ArrayRef)
            }
            DataType::FixedSizeList(element, size) => {
                let array = array.as_fixed_size_list();
                let Some((element, values)) = self.unshred_field(element, array.values())? else {
                    return Ok(None);
                };
                let array = FixedSizeListArray::try_new(
                    Arc::clone(&element),
                    *size,
                    values,
                    array.nulls().cloned(),
                )?;
                (
                    DataType::FixedSizeList(element, *size),
                    Arc::new(array) as ArrayRef,
                )
            }
            DataType::Map(entries_field, sorted) => {
                let array = array.as_map();
                let entries: ArrayRef = Arc::new(array.entries().clone());
                let Some((entries_field, entries)) = self.unshred_field(entries_field, &entries)?
                else {
                    return Ok(None);
                };
                let array = MapArray::try_new(
                    Arc::clone(&entries_field),
                    array.offsets().clone(),
                    entries.as_struct().clone(),
                    array.nulls().cloned(),
                    *sorted,
                )?;
                (
                    DataType::Map(entries_field, *sorted),
                    Arc::new(array) as ArrayRef,
                )
            }
            _ => return Ok(None),
        };

        let (data_type, array) = rewritten;
        Ok(Some((
            Arc::new(field.as_ref().clone().with_data_type(data_type)),
            array,
        )))
    }
}

/// Reconstructs one variant column into the unshredded storage of
/// `crate::arrow::schema::ToArrowSchemaConverter::variant`: required binary `metadata` and
/// `value`. Returns `None` when the column is not shredded.
fn unshred_variant_column(
    field: &FieldRef,
    array: &ArrayRef,
) -> Result<Option<(FieldRef, ArrayRef)>> {
    if !matches!(
        field.data_type(),
        DataType::Struct(fields) if fields.find(TYPED_VALUE).is_some()
    ) {
        return Ok(None);
    }

    let to_error = |message: &str, source| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("{message} for variant column '{}'", field.name()),
        )
        .with_source(source)
    };
    // `try_new` narrows a shredded decimal to the narrowest Variant decimal for its precision
    // (precision <= 9 is decimal4, <= 18 is decimal8). Java picks the width from the Parquet
    // physical type instead (INT32, INT64, else decimal16); the two agree for writers that store
    // decimals in the narrowest physical type, as Spark and Iceberg do.
    let shredded = VariantArray::try_new(array.as_ref())
        .map_err(|err| to_error("Invalid shredded variant storage", err))?;
    let unshredded =
        unshred_variant(&shredded).map_err(|err| to_error("Failed to unshred variant", err))?;

    let metadata = cast(unshredded.metadata_field().as_ref(), &DataType::Binary)?;
    let value = unshredded.value_field().ok_or_else(|| {
        Error::new(
            ErrorKind::Unexpected,
            format!(
                "Unshredding variant column '{}' produced no value",
                field.name()
            ),
        )
    })?;
    let value = cast(value.as_ref(), &DataType::BinaryView)?;
    let value = value.as_binary_view();

    // A non-null variant whose `value` and `typed_value` are both null is missing, which the
    // shredding spec only allows for object fields; like Java's `ParquetVariantReaders` (and
    // the spec's reconstruction), a missing top-level value reads as a Variant null.
    let mut value_builder =
        BinaryBuilder::with_capacity(value.len(), value.total_buffer_bytes_used());
    for row in 0..value.len() {
        if shredded.inner().is_null(row) {
            value_builder.append_null();
        } else if value.is_null(row) {
            value_builder.append_value(VARIANT_NULL);
        } else {
            value_builder.append_value(value.value(row));
        }
    }

    let storage_fields = Fields::from(vec![
        Field::new(METADATA, DataType::Binary, false),
        Field::new(VALUE, DataType::Binary, false),
    ]);
    let array = StructArray::try_new(
        storage_fields.clone(),
        vec![metadata, Arc::new(value_builder.finish())],
        shredded.inner().nulls().cloned(),
    )?;
    Ok(Some((
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(DataType::Struct(storage_fields)),
        ),
        Arc::new(array),
    )))
}

/// Tags every field the Iceberg schema declares as a variant with the `arrow.parquet.variant`
/// extension type, so `arrow_schema_to_schema` folds its storage group back into a Variant.
///
/// Like Java's `TypeWithSchemaVisitor`, a variant is recognized by its Iceberg type, not only by
/// the Parquet VARIANT annotation, which writers that predate the annotation leave out.
pub(super) fn tag_variant_fields(
    arrow_schema: ArrowSchema,
    iceberg_schema: &Schema,
) -> ArrowSchema {
    let fields: Vec<FieldRef> = arrow_schema
        .fields()
        .iter()
        .map(|field| tag_variant_field(field, iceberg_schema))
        .collect();
    ArrowSchema::new_with_metadata(fields, arrow_schema.metadata().clone())
}

fn tag_variant_field(field: &FieldRef, iceberg_schema: &Schema) -> FieldRef {
    let is_variant = field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|field_id| i32::from_str(field_id).ok())
        .and_then(|field_id| iceberg_schema.field_by_id(field_id))
        .is_some_and(|field| matches!(field.field_type.as_ref(), Type::Variant(_)));
    if is_variant {
        let mut tagged = field.as_ref().clone();
        return match tagged.try_with_extension_type(VariantExtensionType) {
            Ok(()) => Arc::new(tagged),
            // Not a struct; leave it for projection to reject as invalid variant storage.
            Err(_) => Arc::clone(field),
        };
    }

    let data_type = match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| tag_variant_field(field, iceberg_schema))
                .collect(),
        ),
        DataType::List(element) => DataType::List(tag_variant_field(element, iceberg_schema)),
        DataType::LargeList(element) => {
            DataType::LargeList(tag_variant_field(element, iceberg_schema))
        }
        DataType::FixedSizeList(element, size) => {
            DataType::FixedSizeList(tag_variant_field(element, iceberg_schema), *size)
        }
        DataType::Map(entries, sorted) => {
            DataType::Map(tag_variant_field(entries, iceberg_schema), *sorted)
        }
        _ => return Arc::clone(field),
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

fn type_contains_variant(field_type: &Type) -> bool {
    match field_type {
        Type::Variant(_) => true,
        Type::Primitive(_) => false,
        Type::Struct(struct_type) => struct_type
            .fields()
            .iter()
            .any(|field| type_contains_variant(&field.field_type)),
        Type::List(list_type) => type_contains_variant(&list_type.element_field.field_type),
        Type::Map(map_type) => {
            type_contains_variant(&map_type.key_field.field_type)
                || type_contains_variant(&map_type.value_field.field_type)
        }
    }
}

fn collect_variant_field_ids(field_type: &Type, field_id: i32, ids: &mut HashSet<i32>) {
    match field_type {
        Type::Variant(_) => {
            ids.insert(field_id);
        }
        Type::Primitive(_) => {}
        Type::Struct(struct_type) => {
            for field in struct_type.fields() {
                collect_variant_field_ids(&field.field_type, field.id, ids);
            }
        }
        Type::List(list_type) => collect_variant_field_ids(
            &list_type.element_field.field_type,
            list_type.element_field.id,
            ids,
        ),
        Type::Map(map_type) => {
            collect_variant_field_ids(&map_type.key_field.field_type, map_type.key_field.id, ids);
            collect_variant_field_ids(
                &map_type.value_field.field_type,
                map_type.value_field.id,
                ids,
            );
        }
    }
}

/// Validates the shredded layout of every projected variant column against the Parquet
/// Variant shredding spec, failing like Java's `VariantReaderBuilder` on a `typed_value` type
/// that has no Variant equivalent.
///
/// Variants are located by Parquet field id; files without field ids rely on the validation
/// `VariantArray::try_new` and `unshred_variant` perform on the decoded columns.
pub(super) fn validate_shredded_variants(
    parquet_schema: &SchemaDescriptor,
    iceberg_schema: &Schema,
    projected_field_ids: &[i32],
) -> Result<()> {
    let mut variant_field_ids = HashSet::new();
    for field_id in projected_field_ids {
        if let Some(field) = iceberg_schema.field_by_id(*field_id) {
            collect_variant_field_ids(&field.field_type, field.id, &mut variant_field_ids);
        }
    }
    if variant_field_ids.is_empty() {
        return Ok(());
    }

    let mut path = Vec::new();
    for field in parquet_schema.root_schema().get_fields() {
        find_and_validate_variants(field, &variant_field_ids, &mut path)?;
    }
    Ok(())
}

fn find_and_validate_variants(
    parquet_type: &ParquetType,
    variant_field_ids: &HashSet<i32>,
    path: &mut Vec<String>,
) -> Result<()> {
    path.push(parquet_type.name().to_string());
    let basic_info = parquet_type.get_basic_info();
    let result = if basic_info.has_id() && variant_field_ids.contains(&basic_info.id()) {
        validate_variant_group(parquet_type, path)
    } else if parquet_type.is_group() {
        parquet_type
            .get_fields()
            .iter()
            .try_for_each(|field| find_and_validate_variants(field, variant_field_ids, path))
    } else {
        Ok(())
    };
    path.pop();
    result
}

fn validate_variant_group(group: &ParquetType, path: &mut Vec<String>) -> Result<()> {
    if !group.is_group() {
        return Err(invalid_variant(path, "a variant must be stored as a group"));
    }
    let metadata = group
        .get_fields()
        .iter()
        .find(|field| field.name() == METADATA);
    match metadata {
        Some(metadata) if is_plain_binary(metadata) => {}
        _ => {
            return Err(invalid_variant(
                path,
                "a variant group must have a binary `metadata` field",
            ));
        }
    }
    validate_shredded_value_group(group, true, path)
}

/// Validates a group holding a shredded value: the top-level variant group, a shredded object
/// field or a shredded array element. It has a binary `value` and/or a `typed_value`.
fn validate_shredded_value_group(
    group: &ParquetType,
    is_variant_root: bool,
    path: &mut Vec<String>,
) -> Result<()> {
    if !group.is_group() {
        return Err(invalid_variant(
            path,
            "a shredded value must be a group of `value` and `typed_value`",
        ));
    }

    let mut has_value = false;
    for field in group.get_fields() {
        path.push(field.name().to_string());
        let result = match field.name() {
            METADATA if is_variant_root => Ok(()),
            VALUE => {
                has_value = true;
                if is_plain_binary(field) {
                    Ok(())
                } else {
                    Err(invalid_variant(
                        path,
                        "`value` must be an unannotated binary",
                    ))
                }
            }
            TYPED_VALUE => {
                has_value = true;
                validate_typed_value(field, path)
            }
            _ => Err(invalid_variant(
                path,
                "unexpected field in a shredded variant group",
            )),
        };
        path.pop();
        result?;
    }

    if has_value {
        Ok(())
    } else {
        Err(invalid_variant(
            path,
            "a shredded value must have at least one of `value` and `typed_value`",
        ))
    }
}

fn validate_typed_value(typed_value: &ParquetType, path: &mut Vec<String>) -> Result<()> {
    if typed_value.is_primitive() {
        return if is_valid_shredded_primitive(typed_value) {
            Ok(())
        } else {
            Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!(
                    "Unsupported shredded value type at {}: {:?} {:?}",
                    path.join("."),
                    typed_value.get_physical_type(),
                    typed_value
                        .get_basic_info()
                        .logical_type_ref()
                        .map(|logical| format!("{logical:?}"))
                        .unwrap_or_else(|| format!(
                            "{:?}",
                            typed_value.get_basic_info().converted_type()
                        )),
                ),
            ))
        };
    }

    let basic_info = typed_value.get_basic_info();
    let is_list = matches!(basic_info.logical_type_ref(), Some(LogicalType::List))
        || basic_info.converted_type() == ConvertedType::LIST;
    if is_list {
        // An array is a 3-level list whose `element` is a shredded value group.
        let [repeated] = typed_value.get_fields() else {
            return Err(invalid_variant(
                path,
                "a shredded array must be a 3-level list",
            ));
        };
        let [element] = repeated.get_fields() else {
            return Err(invalid_variant(
                path,
                "a shredded array must be a 3-level list",
            ));
        };
        if !repeated.is_group() {
            return Err(invalid_variant(
                path,
                "a shredded array must be a 3-level list",
            ));
        }
        path.push(repeated.name().to_string());
        path.push(element.name().to_string());
        let result = validate_shredded_value_group(element, false, path);
        path.truncate(path.len() - 2);
        return result;
    }

    if basic_info.logical_type_ref().is_some() || basic_info.converted_type() != ConvertedType::NONE
    {
        return Err(invalid_variant(
            path,
            "a shredded `typed_value` group must be an object (unannotated group) or a list",
        ));
    }

    // An object: every field is a shredded value group named after the object key.
    typed_value.get_fields().iter().try_for_each(|field| {
        path.push(field.name().to_string());
        let result = validate_shredded_value_group(field, false, path);
        path.pop();
        result
    })
}

/// The Parquet types the shredding spec allows for a primitive `typed_value`, matching the
/// readers Java's `VariantReaderBuilder` builds.
fn is_valid_shredded_primitive(primitive: &ParquetType) -> bool {
    let basic_info = primitive.get_basic_info();
    let logical_type = match basic_info.logical_type_ref() {
        Some(logical_type) => Some(logical_type.clone()),
        None => match logical_type_of_converted(basic_info.converted_type()) {
            Ok(logical_type) => logical_type,
            Err(()) => return false,
        },
    };

    match (primitive.get_physical_type(), logical_type) {
        (_, Some(LogicalType::Decimal { .. })) => matches!(
            primitive.get_physical_type(),
            PhysicalType::INT32
                | PhysicalType::INT64
                | PhysicalType::BYTE_ARRAY
                | PhysicalType::FIXED_LEN_BYTE_ARRAY
        ),
        (
            PhysicalType::BOOLEAN
            | PhysicalType::FLOAT
            | PhysicalType::DOUBLE
            | PhysicalType::INT32,
            None,
        )
        | (PhysicalType::INT64 | PhysicalType::BYTE_ARRAY, None) => true,
        (PhysicalType::INT32, Some(LogicalType::Date)) => true,
        (
            PhysicalType::INT32,
            Some(LogicalType::Integer {
                bit_width: 8 | 16 | 32,
                is_signed: true,
            }),
        ) => true,
        (
            PhysicalType::INT64,
            Some(LogicalType::Integer {
                bit_width: 64,
                is_signed: true,
            }),
        ) => true,
        (
            PhysicalType::INT64,
            Some(LogicalType::Time {
                is_adjusted_to_u_t_c: false,
                unit: TimeUnit::MICROS,
            }),
        ) => true,
        (
            PhysicalType::INT64,
            Some(LogicalType::Timestamp {
                unit: TimeUnit::MICROS | TimeUnit::NANOS,
                ..
            }),
        ) => true,
        (PhysicalType::BYTE_ARRAY, Some(LogicalType::String)) => true,
        (PhysicalType::FIXED_LEN_BYTE_ARRAY, Some(LogicalType::Uuid)) => {
            matches!(
                primitive,
                ParquetType::PrimitiveType {
                    type_length: 16,
                    ..
                }
            )
        }
        _ => false,
    }
}

/// The logical type a legacy converted type implies, or `Err` for converted types with no
/// shredded Variant equivalent.
fn logical_type_of_converted(
    converted_type: ConvertedType,
) -> std::result::Result<Option<LogicalType>, ()> {
    let integer = |bit_width| LogicalType::Integer {
        bit_width,
        is_signed: true,
    };
    Ok(Some(match converted_type {
        ConvertedType::NONE => return Ok(None),
        ConvertedType::UTF8 => LogicalType::String,
        ConvertedType::INT_8 => integer(8),
        ConvertedType::INT_16 => integer(16),
        ConvertedType::INT_32 => integer(32),
        ConvertedType::INT_64 => integer(64),
        ConvertedType::DATE => LogicalType::Date,
        // The precision and scale are not needed to validate the physical type.
        ConvertedType::DECIMAL => LogicalType::Decimal {
            scale: 0,
            precision: 0,
        },
        // Legacy TIMESTAMP_MICROS is adjusted to UTC, which a Variant timestamptz allows; legacy
        // TIME_MICROS is adjusted to UTC too, which a Variant time does not.
        ConvertedType::TIMESTAMP_MICROS => LogicalType::Timestamp {
            is_adjusted_to_u_t_c: true,
            unit: TimeUnit::MICROS,
        },
        _ => return Err(()),
    }))
}

fn is_plain_binary(field: &ParquetType) -> bool {
    field.is_primitive()
        && field.get_physical_type() == PhysicalType::BYTE_ARRAY
        && field.get_basic_info().logical_type_ref().is_none()
        && field.get_basic_info().converted_type() == ConvertedType::NONE
}

fn invalid_variant(path: &[String], message: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!("Invalid shredded variant at {}: {message}", path.join(".")),
    )
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::path::PathBuf;
    use std::sync::Arc;

    use arrow_array::builder::BinaryBuilder;
    use arrow_array::cast::AsArray;
    use arrow_array::{
        Array, ArrayRef, Int32Array, Int64Array, ListArray, MapArray, RecordBatch, StringArray,
        StructArray,
    };
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema, TimeUnit};
    use chrono::{DateTime, Utc};
    use futures::TryStreamExt;
    use parquet::arrow::arrow_writer::ArrowWriterOptions;
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use parquet::file::properties::WriterProperties;
    use parquet::variant::{
        Variant, VariantArray, VariantArrayBuilder, VariantDecimal4, VariantDecimal8,
        json_to_variant, shred_variant, variant_to_json,
    };
    use tempfile::TempDir;
    use uuid::Uuid;

    use crate::arrow::ArrowReaderBuilder;
    use crate::expr::{Bind, Predicate, Reference};
    use crate::io::FileIO;
    use crate::scan::{FileScanTask, FileScanTaskStream};
    use crate::spec::{
        DataFileFormat, Datum, ListType, MapType, NestedField, PrimitiveType, Schema, StructType,
        Type, VariantType,
    };
    use crate::{ErrorKind, Result, Runtime};

    fn with_field_id(field: Field, id: i32) -> Field {
        let mut metadata = field.metadata().clone();
        metadata.insert(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string());
        field.with_metadata(metadata)
    }

    /// The Arrow field of a variant column, tagged with `arrow.parquet.variant` (so the writer
    /// emits the VARIANT logical type) or as a plain struct like writers that predate the
    /// annotation.
    fn variant_field(array: &VariantArray, name: &str, id: i32, annotated: bool) -> Field {
        let field = array.field(name);
        let field = if annotated {
            field
        } else {
            Field::new(name, field.data_type().clone(), field.is_nullable())
        };
        with_field_id(field, id)
    }

    fn variants_from_json(json: &[Option<&str>]) -> VariantArray {
        let json: ArrayRef = Arc::new(StringArray::from(json.to_vec()));
        json_to_variant(&json).unwrap()
    }

    /// Renders unshredded variants as JSON. `variant_to_json` takes `Binary` storage only, so
    /// `BinaryView` storage (as `json_to_variant` builds) is cast first.
    fn to_json(array: &ArrayRef) -> Vec<Option<String>> {
        let array = array.as_struct();
        let as_binary = |name: &str| {
            arrow_cast::cast(array.column_by_name(name).unwrap(), &DataType::Binary).unwrap()
        };
        let storage: ArrayRef = Arc::new(
            StructArray::try_new(
                Fields::from(vec![
                    Field::new("metadata", DataType::Binary, false),
                    Field::new("value", DataType::Binary, false),
                ]),
                vec![as_binary("metadata"), as_binary("value")],
                array.nulls().cloned(),
            )
            .unwrap(),
        );
        variant_to_json(&storage)
            .unwrap()
            .iter()
            .map(|json| json.map(str::to_string))
            .collect()
    }

    fn write_parquet(dir: &TempDir, batch: &RecordBatch) -> PathBuf {
        let path = dir.path().join("data.parquet");
        let options = ArrowWriterOptions::new()
            .with_properties(WriterProperties::builder().build())
            .with_skip_arrow_metadata(true);
        let mut writer = ArrowWriter::try_new_with_options(
            File::create(&path).unwrap(),
            batch.schema(),
            options,
        )
        .unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        path
    }

    async fn read_parquet(
        path: &PathBuf,
        schema: Schema,
        project_field_ids: Vec<i32>,
    ) -> Result<Vec<RecordBatch>> {
        read_parquet_filtered(path, schema, project_field_ids, None).await
    }

    async fn read_parquet_filtered(
        path: &PathBuf,
        schema: Schema,
        project_field_ids: Vec<i32>,
        predicate: Option<Predicate>,
    ) -> Result<Vec<RecordBatch>> {
        let schema = Arc::new(schema);
        let predicate = predicate
            .map(|predicate| predicate.bind(Arc::clone(&schema), false))
            .transpose()?;
        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current()).build();
        let tasks = Box::pin(futures::stream::iter([Ok(FileScanTask::builder()
            .with_file_size_in_bytes(std::fs::metadata(path).unwrap().len())
            .with_start(0)
            .with_length(0)
            .with_data_file_path(path.to_str().unwrap().to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema)
            .with_project_field_ids(project_field_ids)
            .with_predicate(predicate)
            .with_case_sensitive(false)
            .build())])) as FileScanTaskStream;
        reader.read(tasks)?.stream().try_collect().await
    }

    fn variant_schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "v", Type::Variant(VariantType)).into(),
            ])
            .build()
            .unwrap()
    }

    /// Writes `shredded` as column `v` next to an `id` column and reads `v` back.
    async fn round_trip(shredded: &VariantArray, annotated: bool) -> Result<ArrayRef> {
        let ids: ArrayRef = Arc::new(Int32Array::from_iter_values(0..shredded.len() as i32));
        let schema = Arc::new(ArrowSchema::new(vec![
            with_field_id(Field::new("id", DataType::Int32, false), 1),
            variant_field(shredded, "v", 2, annotated),
        ]));
        let batch =
            RecordBatch::try_new(schema, vec![ids, ArrayRef::from(shredded.clone())]).unwrap();
        let dir = TempDir::new().unwrap();
        let path = write_parquet(&dir, &batch);

        let batches = read_parquet(&path, variant_schema(), vec![1, 2]).await?;
        assert_eq!(batches.len(), 1);
        Ok(Arc::clone(batches[0].column(1)))
    }

    /// The read column must be unshredded storage: `{metadata, value}`, both required binary.
    fn assert_unshredded_storage(column: &ArrayRef) {
        let DataType::Struct(fields) = column.data_type() else {
            panic!(
                "variant storage must be a struct, got {}",
                column.data_type()
            );
        };
        assert_eq!(
            fields
                .iter()
                .map(|field| (
                    field.name().as_str(),
                    field.data_type(),
                    field.is_nullable()
                ))
                .collect::<Vec<_>>(),
            vec![
                ("metadata", &DataType::Binary, false),
                ("value", &DataType::Binary, false),
            ]
        );
    }

    #[tokio::test]
    async fn test_read_shredded_primitive_variant() {
        // An int64 shredding: the string and the JSON null don't match the shredded type and
        // stay in `value`; the last row is a SQL NULL.
        let unshredded =
            variants_from_json(&[Some("1"), Some(r#""str""#), Some("null"), Some("-7"), None]);
        let shredded = shred_variant(&unshredded, &DataType::Int64).unwrap();
        assert!(shredded.typed_value_field().is_some());

        for annotated in [true, false] {
            let column = round_trip(&shredded, annotated).await.unwrap();
            assert_unshredded_storage(&column);
            assert_eq!(
                to_json(&column),
                to_json(&ArrayRef::from(unshredded.clone()))
            );
            assert!(column.is_null(4));
        }
    }

    #[tokio::test]
    async fn test_read_shredded_object_variant() {
        // `a` and `b` are shredded; `c` stays in `value` (a partially shredded object), `a` has a
        // mismatched type in the second row, `b` is missing in the third, and the fourth row is
        // not an object at all.
        let unshredded = variants_from_json(&[
            Some(r#"{"a": 1, "b": "x", "c": true}"#),
            Some(r#"{"a": "not an int", "b": "y"}"#),
            Some(r#"{"a": 3}"#),
            Some("5"),
            Some(r#"{"c": {"d": [1, 2]}}"#),
            None,
        ]);
        let shredded = shred_variant(
            &unshredded,
            &DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Utf8, true),
            ])),
        )
        .unwrap();

        let column = round_trip(&shredded, true).await.unwrap();
        assert_unshredded_storage(&column);
        assert_eq!(to_json(&column), to_json(&ArrayRef::from(unshredded)));
    }

    #[tokio::test]
    async fn test_read_shredded_array_variant() {
        let unshredded = variants_from_json(&[
            Some("[1, 2, 3]"),
            Some(r#"[1, "two", null]"#),
            Some("[]"),
            Some(r#"{"not": "an array"}"#),
            None,
        ]);
        let shredded = shred_variant(
            &unshredded,
            &DataType::List(Arc::new(Field::new("element", DataType::Int64, true))),
        )
        .unwrap();

        let column = round_trip(&shredded, true).await.unwrap();
        assert_unshredded_storage(&column);
        assert_eq!(to_json(&column), to_json(&ArrayRef::from(unshredded)));
    }

    #[tokio::test]
    async fn test_read_shredded_typed_primitives_keep_variant_types() {
        // Decimal widths come from the shredded Parquet type (INT32 -> decimal4,
        // INT64 -> decimal8) and timestamps keep their unit and time zone.
        let timestamp = DateTime::<Utc>::from_timestamp_micros(1_700_000_000_123_456).unwrap();
        let uuid = Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);
        let cases: Vec<(Vec<Variant<'static, 'static>>, DataType)> = vec![
            (
                vec![
                    Variant::from(VariantDecimal4::try_new(12_345, 2).unwrap()),
                    Variant::from(VariantDecimal4::try_new(-1, 2).unwrap()),
                ],
                DataType::Decimal32(9, 2),
            ),
            (
                vec![Variant::from(
                    VariantDecimal8::try_new(1_234_567_890_123, 4).unwrap(),
                )],
                DataType::Decimal64(18, 4),
            ),
            (
                vec![Variant::from(timestamp)],
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            ),
            (
                vec![Variant::from(timestamp.naive_utc())],
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            (
                vec![Variant::from(true), Variant::from(false)],
                DataType::Boolean,
            ),
            (vec![Variant::from(1.5_f64)], DataType::Float64),
            (vec![Variant::from(7_i8)], DataType::Int8),
            (vec![Variant::from(7_i16)], DataType::Int16),
            (vec![Variant::from(7_i32)], DataType::Int32),
            (
                vec![Variant::from(
                    chrono::NaiveDate::from_ymd_opt(2024, 2, 29).unwrap(),
                )],
                DataType::Date32,
            ),
            (vec![Variant::from(&b"bytes"[..])], DataType::Binary),
            (vec![Variant::from(uuid)], DataType::FixedSizeBinary(16)),
        ];

        for (values, shredded_type) in cases {
            let mut builder = VariantArrayBuilder::new(values.len());
            for value in &values {
                builder.append_variant(value.clone());
            }
            let unshredded = builder.build();
            let shredded = shred_variant(&unshredded, &shredded_type).unwrap();

            let result = round_trip(&shredded, true).await;
            if shredded_type == DataType::FixedSizeBinary(16) {
                // Without the UUID annotation (which the Arrow writer only adds for the
                // `arrow.uuid` extension) a FIXED_LEN_BYTE_ARRAY is not a valid shredded type.
                assert_eq!(result.unwrap_err().kind(), ErrorKind::FeatureUnsupported);
                continue;
            }
            let column = result.unwrap();
            let read = VariantArray::try_new(column.as_ref()).unwrap();
            for (row, expected) in values.iter().enumerate() {
                assert_eq!(&read.value(row), expected, "shredded as {shredded_type}");
            }
        }
    }

    #[tokio::test]
    async fn test_read_shredded_variant_missing_top_level_value_is_variant_null() {
        // A non-null variant whose `value` and `typed_value` are both null is missing; Java
        // reads it as a Variant null.
        let metadata = variants_from_json(&[Some("null")]).metadata_field().clone();
        let metadata_row = metadata.as_binary_view().value(0).to_vec();
        let mut metadata_builder = BinaryBuilder::new();
        for _ in 0..3 {
            metadata_builder.append_value(&metadata_row);
        }
        let mut value_builder = BinaryBuilder::new();
        value_builder.append_null();
        value_builder.append_null();
        value_builder.append_null();
        let storage = StructArray::try_new(
            Fields::from(vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, true),
                Field::new("typed_value", DataType::Int64, true),
            ]),
            vec![
                Arc::new(metadata_builder.finish()),
                Arc::new(value_builder.finish()),
                Arc::new(Int64Array::from(vec![Some(4), None, None])),
            ],
            Some(NullBuffer::from(vec![true, true, false])),
        )
        .unwrap();
        let shredded = VariantArray::try_new(&storage).unwrap();

        let column = round_trip(&shredded, true).await.unwrap();
        assert_unshredded_storage(&column);
        assert_eq!(
            to_json(&column),
            vec![Some("4".to_string()), Some("null".to_string()), None]
        );
    }

    #[tokio::test]
    async fn test_read_shredded_variant_rejects_value_and_typed_value_both_set() {
        // Outside of objects, the spec forbids a non-null `value` next to a non-null
        // `typed_value`; engines should fail.
        let unshredded = variants_from_json(&[Some("1")]);
        let metadata = unshredded.metadata_field().clone();
        let value = unshredded.value_field().unwrap().clone();
        let storage = StructArray::try_new(
            Fields::from(vec![
                Field::new("metadata", metadata.data_type().clone(), false),
                Field::new("value", value.data_type().clone(), true),
                Field::new("typed_value", DataType::Int64, true),
            ]),
            vec![metadata, value, Arc::new(Int64Array::from(vec![1]))],
            None,
        )
        .unwrap();
        let shredded = VariantArray::try_new(&storage).unwrap();

        let error = round_trip(&shredded, true).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
    }

    #[tokio::test]
    async fn test_read_variant_only_projection() {
        let unshredded = variants_from_json(&[Some(r#"{"a": 1}"#), Some(r#"{"a": 2}"#)]);
        let shredded = shred_variant(
            &unshredded,
            &DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int64, true)])),
        )
        .unwrap();
        let ids: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let schema = Arc::new(ArrowSchema::new(vec![
            with_field_id(Field::new("id", DataType::Int32, false), 1),
            variant_field(&shredded, "v", 2, true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![ids, ArrayRef::from(shredded)]).unwrap();
        let dir = TempDir::new().unwrap();
        let path = write_parquet(&dir, &batch);

        let batches = read_parquet(&path, variant_schema(), vec![2])
            .await
            .unwrap();
        assert_eq!(batches[0].num_columns(), 1);
        assert_unshredded_storage(batches[0].column(0));
        assert_eq!(
            to_json(batches[0].column(0)),
            to_json(&ArrayRef::from(unshredded))
        );

        // A row filter on another column keeps working next to a shredded variant.
        let batches = read_parquet_filtered(
            &path,
            variant_schema(),
            vec![1, 2],
            Some(Reference::new("id").greater_than(Datum::int(1))),
        )
        .await
        .unwrap();
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(
            to_json(batches[0].column(1)),
            vec![Some(r#"{"a":2}"#.to_string())]
        );

        // Projecting only the other column never touches the variant.
        let batches = read_parquet(&path, variant_schema(), vec![1])
            .await
            .unwrap();
        assert_eq!(batches[0].num_columns(), 1);
        assert_eq!(batches[0].column(0).data_type(), &DataType::Int32);
    }

    #[tokio::test]
    async fn test_read_shredded_variants_nested_in_struct_list_and_map() {
        let unshredded =
            variants_from_json(&[Some(r#"{"a": 1}"#), Some(r#"{"a": "x"}"#), Some("2"), None]);
        let shredded = shred_variant(
            &unshredded,
            &DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int64, true)])),
        )
        .unwrap();
        let shredded_array = ArrayRef::from(shredded.clone());
        let expected = to_json(&ArrayRef::from(unshredded));

        // struct<v: variant>, one variant per row.
        let struct_fields = Fields::from(vec![variant_field(&shredded, "v", 11, true)]);
        let structs = StructArray::try_new(
            struct_fields.clone(),
            vec![Arc::clone(&shredded_array)],
            None,
        )
        .unwrap();
        // list<variant>: [v0, v1], [v2, v3], [], null.
        let element = Arc::new(variant_field(&shredded, "element", 13, true));
        let lists = ListArray::try_new(
            Arc::clone(&element),
            OffsetBuffer::from_lengths([2, 2, 0, 0]),
            Arc::clone(&shredded_array),
            Some(NullBuffer::from(vec![true, true, true, false])),
        )
        .unwrap();
        // map<string, variant>: {k0: v0, k1: v1}, {k2: v2}, {k3: v3}, {}.
        let entries_fields = Fields::from(vec![
            with_field_id(Field::new("key", DataType::Utf8, false), 15),
            variant_field(&shredded, "value", 16, true),
        ]);
        let entries = StructArray::try_new(
            entries_fields.clone(),
            vec![
                Arc::new(StringArray::from(vec!["k0", "k1", "k2", "k3"])),
                Arc::clone(&shredded_array),
            ],
            None,
        )
        .unwrap();
        let entries_field = Arc::new(Field::new(
            "key_value",
            DataType::Struct(entries_fields),
            false,
        ));
        let maps = MapArray::try_new(
            Arc::clone(&entries_field),
            OffsetBuffer::from_lengths([2, 1, 1, 0]),
            entries,
            None,
            false,
        )
        .unwrap();

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            with_field_id(Field::new("s", DataType::Struct(struct_fields), false), 10),
            with_field_id(Field::new("l", DataType::List(element), true), 12),
            with_field_id(
                Field::new("m", DataType::Map(entries_field, false), false),
                14,
            ),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(structs), Arc::new(lists), Arc::new(maps)],
        )
        .unwrap();
        let dir = TempDir::new().unwrap();
        let path = write_parquet(&dir, &batch);

        let variant = || Type::Variant(VariantType);
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(
                    10,
                    "s",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(11, "v", variant()).into(),
                    ])),
                )
                .into(),
                NestedField::optional(
                    12,
                    "l",
                    Type::List(ListType::new(
                        NestedField::list_element(13, variant(), false).into(),
                    )),
                )
                .into(),
                NestedField::required(
                    14,
                    "m",
                    Type::Map(MapType::new(
                        NestedField::map_key_element(15, Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::map_value_element(16, variant(), false).into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let batches = read_parquet(&path, schema, vec![10, 12, 14]).await.unwrap();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];

        let struct_variants = batch.column(0).as_struct().column(0);
        assert_unshredded_storage(struct_variants);
        assert_eq!(to_json(struct_variants), expected);

        let lists = batch.column(1).as_list::<i32>();
        assert_unshredded_storage(lists.values());
        assert_eq!(to_json(lists.values()), expected);
        assert!(lists.is_null(3));

        let map_values = batch.column(2).as_map().values();
        assert_unshredded_storage(map_values);
        assert_eq!(to_json(map_values), expected);
    }

    #[tokio::test]
    async fn test_struct_with_typed_value_field_is_not_unshredded() {
        // Only Iceberg variants are unshredded, never a user struct that happens to use the
        // shredding field names.
        let fields = Fields::from(vec![
            with_field_id(Field::new("metadata", DataType::Binary, false), 2),
            with_field_id(Field::new("value", DataType::Binary, true), 3),
            with_field_id(Field::new("typed_value", DataType::Int64, true), 4),
        ]);
        let mut metadata = BinaryBuilder::new();
        metadata.append_value(b"m");
        let mut value = BinaryBuilder::new();
        value.append_value(b"v");
        let structs = StructArray::try_new(
            fields.clone(),
            vec![
                Arc::new(metadata.finish()),
                Arc::new(value.finish()),
                Arc::new(Int64Array::from(vec![5])),
            ],
            None,
        )
        .unwrap();
        let arrow_schema = Arc::new(ArrowSchema::new(vec![with_field_id(
            Field::new("s", DataType::Struct(fields), false),
            1,
        )]));
        let batch = RecordBatch::try_new(arrow_schema, vec![Arc::new(structs)]).unwrap();
        let dir = TempDir::new().unwrap();
        let path = write_parquet(&dir, &batch);

        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(
                    1,
                    "s",
                    Type::Struct(StructType::new(vec![
                        NestedField::required(
                            2,
                            "metadata",
                            Type::Primitive(PrimitiveType::Binary),
                        )
                        .into(),
                        NestedField::optional(3, "value", Type::Primitive(PrimitiveType::Binary))
                            .into(),
                        NestedField::optional(
                            4,
                            "typed_value",
                            Type::Primitive(PrimitiveType::Long),
                        )
                        .into(),
                    ])),
                )
                .into(),
                NestedField::optional(5, "v", Type::Variant(VariantType)).into(),
            ])
            .build()
            .unwrap();

        let batches = read_parquet(&path, schema, vec![1]).await.unwrap();
        let structs = batches[0].column(0).as_struct();
        assert_eq!(structs.num_columns(), 3);
        assert_eq!(
            structs
                .column_by_name("typed_value")
                .unwrap()
                .as_primitive::<arrow_array::types::Int64Type>()
                .value(0),
            5
        );
    }

    #[tokio::test]
    async fn test_rewrite_shredded_variant_file_with_iceberg_writer() {
        use crate::writer::file_writer::{FileWriter, FileWriterBuilder, ParquetWriterBuilder};

        // What compaction does: read a shredded file, write the rows with the Iceberg Parquet
        // writer, and read the new (unshredded) file back.
        let unshredded = variants_from_json(&[
            Some(r#"{"a": 1, "b": "x"}"#),
            Some(r#"{"a": "y"}"#),
            Some("[1, 2]"),
            Some("null"),
            None,
        ]);
        let expected = to_json(&ArrayRef::from(unshredded.clone()));
        let shredded = shred_variant(
            &unshredded,
            &DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int64, true)])),
        )
        .unwrap();
        let ids: ArrayRef = Arc::new(Int32Array::from_iter_values(0..shredded.len() as i32));
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            with_field_id(Field::new("id", DataType::Int32, false), 1),
            variant_field(&shredded, "v", 2, true),
        ]));
        let batch =
            RecordBatch::try_new(arrow_schema, vec![ids, ArrayRef::from(shredded)]).unwrap();
        let dir = TempDir::new().unwrap();
        let shredded_path = write_parquet(&dir, &batch);

        let batches = read_parquet(&shredded_path, variant_schema(), vec![1, 2])
            .await
            .unwrap();

        let rewritten_path = dir.path().join("rewritten.parquet");
        let file_io = FileIO::new_with_fs();
        let mut writer = ParquetWriterBuilder::new(
            WriterProperties::builder().build(),
            Arc::new(variant_schema()),
        )
        .build(
            file_io
                .new_output(rewritten_path.to_str().unwrap())
                .unwrap(),
        )
        .await
        .unwrap();
        for batch in &batches {
            writer.write(batch).await.unwrap();
        }
        let data_files = writer.close().await.unwrap();
        assert_eq!(data_files.len(), 1);

        let file = File::open(&rewritten_path).unwrap();
        let metadata = parquet::file::reader::FileReader::metadata(
            &parquet::file::reader::SerializedFileReader::new(file).unwrap(),
        )
        .clone();
        assert!(
            metadata
                .file_metadata()
                .schema_descr()
                .columns()
                .iter()
                .all(|column| !column.path().string().contains("typed_value")),
            "the rewritten file must be unshredded"
        );

        let batches = read_parquet(&rewritten_path, variant_schema(), vec![1, 2])
            .await
            .unwrap();
        assert_unshredded_storage(batches[0].column(1));
        assert_eq!(to_json(batches[0].column(1)), expected);
    }

    #[test]
    fn test_unshredder_is_skipped_without_variants() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );
        assert!(super::VariantUnshredder::try_new(schema).is_none());
        assert!(super::VariantUnshredder::try_new(Arc::new(variant_schema())).is_some());
    }
}
