// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "otterbrix/translators/input/decimal_text.hpp"
#include "otterbrix/translators/output/chunk_to_arrow.hpp"
#include "otterbrix/translators/output/uuid_to_text.hpp"

#include <catch2/catch_all.hpp>

#include <arrow/api.h>
#include <arrow/extension/uuid.h>

#include <cstdint>
#include <memory_resource>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

using namespace components::types;

namespace {

// Build a flat struct type with named scalar children for schema tests.
complex_logical_type make_struct(std::vector<std::pair<std::string, logical_type>> cols) {
    std::pmr::vector<complex_logical_type> fields(std::pmr::new_delete_resource());
    fields.reserve(cols.size());
    for (auto& [name, lt] : cols) {
        fields.emplace_back(lt);
        fields.back().set_alias(name);
    }
    return complex_logical_type::create_struct("", std::move(fields));
}

// The existing schema cases assert on the Arrow schema itself; the helper checks
// the result before unwrapping it, so a conversion error fails the case.
template<typename Types>
std::shared_ptr<arrow::Schema> schema_of(const Types& types) {
    auto converted = to_arrow_schema(std::pmr::new_delete_resource(), types);
    REQUIRE_FALSE(converted.has_error());
    return converted.value();
}

} // namespace

TEST_CASE("to_arrow_schema(struct): scalar types map to correct Arrow types") {
    auto struct_t = make_struct({
        {"flag",   logical_type::BOOLEAN},
        {"i8",    logical_type::TINYINT},
        {"i16",   logical_type::SMALLINT},
        {"i32",   logical_type::INTEGER},
        {"i64",   logical_type::BIGINT},
        {"u8",    logical_type::UTINYINT},
        {"u16",   logical_type::USMALLINT},
        {"u32",   logical_type::UINTEGER},
        {"u64",   logical_type::UBIGINT},
        {"f32",   logical_type::FLOAT},
        {"f64",   logical_type::DOUBLE},
        {"txt",   logical_type::TEXT},
    });

    auto schema = schema_of(struct_t);
    REQUIRE(schema->num_fields() == 12);

    REQUIRE(schema->field(0)->type()->id()  == arrow::Type::BOOL);
    REQUIRE(schema->field(1)->type()->id()  == arrow::Type::INT8);
    REQUIRE(schema->field(2)->type()->id()  == arrow::Type::INT16);
    REQUIRE(schema->field(3)->type()->id()  == arrow::Type::INT32);
    REQUIRE(schema->field(4)->type()->id()  == arrow::Type::INT64);
    REQUIRE(schema->field(5)->type()->id()  == arrow::Type::UINT8);
    REQUIRE(schema->field(6)->type()->id()  == arrow::Type::UINT16);
    REQUIRE(schema->field(7)->type()->id()  == arrow::Type::UINT32);
    REQUIRE(schema->field(8)->type()->id()  == arrow::Type::UINT64);
    REQUIRE(schema->field(9)->type()->id()  == arrow::Type::FLOAT);
    REQUIRE(schema->field(10)->type()->id() == arrow::Type::DOUBLE);
    REQUIRE(schema->field(11)->type()->id() == arrow::Type::STRING);
}

TEST_CASE("to_arrow_schema(struct): field names are preserved") {
    auto struct_t = make_struct({{"user_id", logical_type::INTEGER}, {"email", logical_type::TEXT}});

    auto schema = schema_of(struct_t);

    REQUIRE(schema->field(0)->name() == "user_id");
    REQUIRE(schema->field(1)->name() == "email");
}

TEST_CASE("to_arrow_schema(struct): NA type maps to arrow::null()") {
    auto struct_t = make_struct({{"null_col", logical_type::NA}});

    auto schema = schema_of(struct_t);

    REQUIRE(schema->num_fields() == 1);
    REQUIRE(schema->field(0)->type()->id() == arrow::Type::NA);
}

TEST_CASE("to_arrow_schema(struct): non-STRUCT input (NA) produces empty schema") {
    // When the input is not a STRUCT, to_arrow_schema returns an empty schema.
    complex_logical_type na_type{logical_type::NA};
    auto schema = schema_of(na_type);
    REQUIRE(schema->num_fields() == 0);
}

TEST_CASE("to_arrow_schema(struct): empty struct produces zero-field schema") {
    auto empty = complex_logical_type::create_struct(
        "",
        std::pmr::vector<complex_logical_type>(std::pmr::new_delete_resource()));
    auto schema = schema_of(empty);
    REQUIRE(schema->num_fields() == 0);
}

TEST_CASE("to_arrow_schema(struct): LIST child maps to arrow::list()") {
    auto inner = complex_logical_type{logical_type::INTEGER};
    auto list_t = complex_logical_type::create_list(inner, "items");

    std::pmr::vector<complex_logical_type> fields({list_t}, std::pmr::new_delete_resource());
    auto struct_t = complex_logical_type::create_struct("", fields);

    auto schema = schema_of(struct_t);

    REQUIRE(schema->num_fields() == 1);
    REQUIRE(schema->field(0)->type()->id() == arrow::Type::LIST);
}

TEST_CASE("to_arrow_schema(struct): ARRAY child maps to arrow::list()") {
    auto inner = complex_logical_type{logical_type::DOUBLE};
    auto arr_t = complex_logical_type::create_array(inner, 4, "coords");

    std::pmr::vector<complex_logical_type> fields({arr_t}, std::pmr::new_delete_resource());
    auto struct_t = complex_logical_type::create_struct("", fields);

    auto schema = schema_of(struct_t);

    REQUIRE(schema->num_fields() == 1);
    // ARRAY emits variable-length list on the Arrow wire — same id as LIST.
    REQUIRE(schema->field(0)->type()->id() == arrow::Type::LIST);
}

TEST_CASE("to_arrow_schema(struct): nested STRUCT child maps to arrow::struct_()") {
    auto inner = make_struct({{"x", logical_type::INTEGER}, {"y", logical_type::DOUBLE}});
    inner.set_alias("point");
    std::pmr::vector<complex_logical_type> fields({inner}, std::pmr::new_delete_resource());
    auto outer = complex_logical_type::create_struct("", fields);

    auto schema = schema_of(outer);

    REQUIRE(schema->num_fields() == 1);
    REQUIRE(schema->field(0)->type()->id() == arrow::Type::STRUCT);

    // The nested struct should carry its own fields.
    auto nested = std::static_pointer_cast<arrow::StructType>(schema->field(0)->type());
    REQUIRE(nested->num_fields() == 2);
    REQUIRE(nested->field(0)->name() == "x");
    REQUIRE(nested->field(1)->name() == "y");
}

TEST_CASE("to_arrow_schema(vec): vector overload works like struct overload") {
    std::pmr::vector<complex_logical_type> types{std::pmr::new_delete_resource()};
    complex_logical_type t1{logical_type::INTEGER};
    t1.set_alias("id");
    complex_logical_type t2{logical_type::TEXT};
    t2.set_alias("name");
    types.push_back(t1);
    types.push_back(t2);

    auto schema = schema_of(types);

    REQUIRE(schema->num_fields() == 2);
    REQUIRE(schema->field(0)->name() == "id");
    REQUIRE(schema->field(0)->type()->id() == arrow::Type::INT32);
    REQUIRE(schema->field(1)->name() == "name");
    REQUIRE(schema->field(1)->type()->id() == arrow::Type::STRING);
}

// ── columns without an alias ──────────────────────────────────────────────────
// A column built from a bare logical_type carries no alias at all, and alias()
// asserts on it; the schema conversion must not read it blindly.

TEST_CASE("to_arrow_schema(vec): a column without an alias becomes a field named ?column?") {
    std::pmr::vector<complex_logical_type> types{std::pmr::new_delete_resource()};
    types.emplace_back(logical_type::INTEGER);
    complex_logical_type named{logical_type::TEXT};
    named.set_alias("name");
    types.push_back(named);

    auto schema = schema_of(types);

    REQUIRE(schema->num_fields() == 2);
    REQUIRE(schema->field(0)->name() == "?column?");
    REQUIRE(schema->field(0)->type()->id() == arrow::Type::INT32);
    REQUIRE(schema->field(1)->name() == "name");
}

TEST_CASE("to_arrow_schema(struct): a child without an alias becomes a field named ?column?") {
    std::pmr::vector<complex_logical_type> fields(std::pmr::new_delete_resource());
    fields.emplace_back(logical_type::DOUBLE);
    auto struct_t = complex_logical_type::create_struct("", std::move(fields));

    auto schema = schema_of(struct_t);

    REQUIRE(schema->num_fields() == 1);
    REQUIRE(schema->field(0)->name() == "?column?");
    REQUIRE(schema->field(0)->type()->id() == arrow::Type::DOUBLE);
}

TEST_CASE("to_arrow_schema(struct): a nested STRUCT child without an alias does not crash") {
    std::pmr::vector<complex_logical_type> inner_fields(std::pmr::new_delete_resource());
    inner_fields.emplace_back(logical_type::INTEGER);
    auto inner = complex_logical_type::create_struct("", std::move(inner_fields));
    std::pmr::vector<complex_logical_type> fields({inner}, std::pmr::new_delete_resource());
    auto outer = complex_logical_type::create_struct("", fields);

    auto schema = schema_of(outer);

    REQUIRE(schema->num_fields() == 1);
    REQUIRE(schema->field(0)->type()->id() == arrow::Type::STRUCT);
    auto nested = std::static_pointer_cast<arrow::StructType>(schema->field(0)->type());
    REQUIRE(nested->num_fields() == 1);
    REQUIRE(nested->field(0)->name() == "?column?");
}

// ── the 128-bit width ─────────────────────────────────────────────────────────
// UHUGEINT and BIT have no Arrow counterpart in the stream; the conversion reports
// them as an error on the caller's resource instead of unwinding. HUGEINT maps to
// decimal128(38, 0) — the only 128-bit integral carrier Arrow offers, with scale 0
// leaving the value an integer — and UUID to Arrow's canonical arrow.uuid.

TEST_CASE("to_arrow_schema(vec): a HUGEINT column maps to decimal128(38, 0)") {
    std::pmr::vector<complex_logical_type> types{std::pmr::new_delete_resource()};
    types.emplace_back(logical_type::BIGINT, "id");
    types.emplace_back(logical_type::HUGEINT, "wide");

    auto schema = schema_of(types);

    REQUIRE(schema->num_fields() == 2);
    REQUIRE(schema->field(0)->type()->id() == arrow::Type::INT64);
    REQUIRE(schema->field(1)->name() == "wide");
    REQUIRE(schema->field(1)->type()->id() == arrow::Type::DECIMAL128);
    const auto& decimal = static_cast<const arrow::Decimal128Type&>(*schema->field(1)->type());
    REQUIRE(decimal.precision() == 38);
    REQUIRE(decimal.scale() == 0);
}

TEST_CASE("to_arrow_schema(vec): a UHUGEINT column is unimplemented_yet naming the column") {
    // decimal128 is signed, so it cannot carry the upper half of a 128-bit
    // unsigned range; UINT128 keeps its refusal where HUGEINT gained a mapping.
    std::pmr::vector<complex_logical_type> types{std::pmr::new_delete_resource()};
    types.emplace_back(logical_type::BIGINT, "id");
    types.emplace_back(logical_type::UHUGEINT, "wide");

    auto schema = to_arrow_schema(std::pmr::new_delete_resource(), types);

    REQUIRE(schema.has_error());
    REQUIRE(schema.error().type == core::error_code_t::unimplemented_yet);
    REQUIRE(std::string_view{schema.error().what.c_str()}.find("wide") != std::string_view::npos);
}

TEST_CASE("to_arrow_schema(struct): a DECIMAL needing 128-bit storage maps to decimal128 with its scale") {
    // 38 is both the engine's widest DECIMAL precision (DECIMAL_MAX_WIDTH) and the widest
    // decimal128 declares (Decimal128Type::kMaxPrecision), so the two windows coincide and the
    // widest DECIMAL the engine can build still has a carrier — no decimal256, no refusal.
    std::pmr::vector<complex_logical_type> fields(std::pmr::new_delete_resource());
    auto amount = complex_logical_type::create_decimal(std::pmr::new_delete_resource(), 38, 10, "amount");
    REQUIRE_FALSE(amount.has_error());
    fields.push_back(amount.value());
    auto struct_t = complex_logical_type::create_struct("", std::move(fields));

    auto schema = schema_of(struct_t);

    REQUIRE(schema->num_fields() == 1);
    REQUIRE(schema->field(0)->name() == "amount");
    REQUIRE(schema->field(0)->type()->id() == arrow::Type::DECIMAL128);
    const auto& declared = static_cast<const arrow::Decimal128Type&>(*schema->field(0)->type());
    REQUIRE(declared.precision() == 38);
    REQUIRE(declared.scale() == 10);
}

TEST_CASE("to_arrow_schema(struct): a DECIMAL that fits 64 bits maps to decimal128 with its scale") {
    // Its physical type is INT64 — shared with BIGINT — and mapping by that is what dropped the
    // scale: the column went out as a bare int64 of the unscaled integer, so DECIMAL(18, 4)
    // 1.2345 reached the client as 12345 under a schema that could not say otherwise.
    std::pmr::vector<complex_logical_type> fields(std::pmr::new_delete_resource());
    auto amount = complex_logical_type::create_decimal(std::pmr::new_delete_resource(), 18, 4, "amount");
    REQUIRE_FALSE(amount.has_error());
    REQUIRE(amount.value().to_physical_type() == physical_type::INT64);
    fields.push_back(amount.value());
    auto struct_t = complex_logical_type::create_struct("", std::move(fields));

    auto schema = schema_of(struct_t);

    REQUIRE(schema->num_fields() == 1);
    REQUIRE(schema->field(0)->type()->id() == arrow::Type::DECIMAL128);
    const auto& declared = static_cast<const arrow::Decimal128Type&>(*schema->field(0)->type());
    REQUIRE(declared.precision() == 18);
    REQUIRE(declared.scale() == 4);
}

TEST_CASE("to_arrow_schema(struct): an unmappable LIST element propagates the error") {
    auto list_t = complex_logical_type::create_list(complex_logical_type{logical_type::UHUGEINT}, "items");
    std::pmr::vector<complex_logical_type> fields({list_t}, std::pmr::new_delete_resource());
    auto struct_t = complex_logical_type::create_struct("", fields);

    auto schema = to_arrow_schema(std::pmr::new_delete_resource(), struct_t);

    REQUIRE(schema.has_error());
    REQUIRE(schema.error().type == core::error_code_t::unimplemented_yet);
}

TEST_CASE("to_arrow_schema(vec): the error message lives on the caller's resource") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    std::pmr::vector<complex_logical_type> types{&arena};
    types.emplace_back(logical_type::UHUGEINT, "wide");

    auto schema = to_arrow_schema(&arena, types);

    REQUIRE(schema.has_error());
    REQUIRE(schema.error().what.get_allocator().resource() == &arena);
}

// ── chunk_to_record_batch ─────────────────────────────────────────────────────

using components::vector::data_chunk_t;

namespace {

    std::pmr::vector<complex_logical_type> named_types(std::pmr::memory_resource* res,
                                                       std::vector<std::pair<std::string, logical_type>> cols) {
        std::pmr::vector<complex_logical_type> types{res};
        for (auto& [name, lt] : cols) {
            types.emplace_back(lt, name);
        }
        return types;
    }

} // namespace

TEST_CASE("chunk_to_record_batch: an unnamed column (SELECT 1) rides under ?column?") {
    // The wire names what the engine leaves unnamed, as PostgreSQL does; only
    // the file writers demand a written name (their own unnamed-column tests).
    auto* res = std::pmr::new_delete_resource();
    std::pmr::vector<complex_logical_type> types{res};
    types.emplace_back(logical_type::BIGINT); // no alias: the engine's SELECT 1 column
    data_chunk_t chunk(res, types, 1);
    chunk.set_cardinality(1);
    chunk.set_value(0, 0, int64_t{1});

    auto batch = chunk_to_record_batch(res, chunk);
    INFO("error: " << batch.error().what.c_str());
    REQUIRE_FALSE(batch.has_error());
    const auto& rb = *batch.value();
    REQUIRE(rb.num_rows() == 1);
    REQUIRE(rb.schema()->field(0)->name() == "?column?");
    REQUIRE(static_cast<const arrow::Int64Array&>(*rb.column(0)).Value(0) == 1);
}

TEST_CASE("chunk_to_record_batch: a HUGEINT column carries values no 64-bit column could") {
    // The point of the 128-bit carrier: the values below do not fit int64, and the
    // decimal128 words must be assembled from the raw two's-complement integer
    // rather than rescaled, so a negative value stays negative.
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res, {{"wide", logical_type::HUGEINT}});
    data_chunk_t chunk(res, types, 3);
    chunk.set_cardinality(3);
    const auto positive = absl::MakeInt128(1, 0);  // 2^64, past the int64 range
    chunk.set_value(0, 0, positive);
    chunk.set_value(0, 1, -positive);
    chunk.data[0].set_null(2, true);

    auto batch = chunk_to_record_batch(res, chunk);
    INFO("error: " << batch.error().what.c_str());
    REQUIRE_FALSE(batch.has_error());
    const auto& rb = *batch.value();
    REQUIRE(rb.num_rows() == 3);
    REQUIRE(rb.schema()->field(0)->name() == "wide");
    REQUIRE(rb.schema()->field(0)->type()->id() == arrow::Type::DECIMAL128);
    const auto& wide = static_cast<const arrow::Decimal128Array&>(*rb.column(0));
    REQUIRE(wide.FormatValue(0) == "18446744073709551616");
    REQUIRE(wide.FormatValue(1) == "-18446744073709551616");
    REQUIRE(wide.IsNull(2));
}

TEST_CASE("chunk_to_record_batch: a hugeint decimal128 can declare is appended and the batch validates") {
    // The companion of the refusal below: at the edge of the precision window the value
    // is carried, and Arrow's own full validation accepts the array — which is what the
    // refusal protects.
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res, {{"wide", logical_type::HUGEINT}});
    data_chunk_t chunk(res, types, 2);
    chunk.set_cardinality(2);
    components::types::int128_t max_declarable = 1;
    for (int i = 0; i < 38; ++i) {
        max_declarable *= 10;
    }
    max_declarable -= 1; // 10^38 - 1, the largest decimal128(38, 0) may declare
    chunk.set_value(0, 0, max_declarable);
    chunk.set_value(0, 1, -max_declarable);

    auto batch = chunk_to_record_batch(res, chunk);
    INFO("error: " << batch.error().what.c_str());
    REQUIRE_FALSE(batch.has_error());
    INFO("validation: " << batch.value()->ValidateFull().ToString());
    REQUIRE(batch.value()->ValidateFull().ok());
    const auto& wide = static_cast<const arrow::Decimal128Array&>(*batch.value()->column(0));
    REQUIRE(wide.FormatValue(0) == "99999999999999999999999999999999999999");
    REQUIRE(wide.FormatValue(1) == "-99999999999999999999999999999999999999");
}

TEST_CASE("chunk_to_record_batch: a hugeint past 10^38 is refused, naming the column and the value") {
    // int128 runs to ±1.7e38, decimal128(38, 0) only to ±(10^38 - 1). Arrow appends such
    // a value without complaint and reads it back unchanged, but ValidateFull calls the
    // array Invalid ("does not fit in precision of decimal128(38, 0)") and the parquet
    // spec forbids writing it, so a consumer is free to reject it or read NULL. Refusing
    // here is what keeps every batch this builds valid under the schema it declares.
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res, {{"wide", logical_type::HUGEINT}});
    data_chunk_t chunk(res, types, 1);
    chunk.set_cardinality(1);
    components::types::int128_t tail = 1;
    for (int i = 0; i < 38; ++i) {
        tail *= 10; // exactly 10^38
    }
    chunk.set_value(0, 0, tail);

    auto batch = chunk_to_record_batch(res, chunk);

    REQUIRE(batch.has_error());
    REQUIRE(batch.error().type == core::error_code_t::numeric_value_out_of_range);
    REQUIRE(std::string_view{batch.error().what.c_str()}.find("wide") != std::string_view::npos);
    REQUIRE(std::string_view{batch.error().what.c_str()}.find("100000000000000000000000000000000000000") !=
            std::string_view::npos);
}

TEST_CASE("chunk_to_record_batch: a DECIMAL keeps its scale so the value is the number it stored") {
    // The engine stores a DECIMAL as the unscaled integer value * 10^scale at the width
    // its precision needs: DECIMAL(18, 4) 1.2345 is the int64 payload 12345. Mapping the
    // column by its PHYSICAL type makes that payload a bare int64 on the wire, and the
    // client reads 12345 — the scale is nowhere in the schema to put the point back.
    auto* res = std::pmr::new_delete_resource();
    auto amount = complex_logical_type::create_decimal(res, 18, 4, "amount");
    REQUIRE_FALSE(amount.has_error());
    std::pmr::vector<complex_logical_type> types{res};
    types.push_back(amount.value());

    data_chunk_t chunk(res, types, 3);
    chunk.set_cardinality(3);
    tsl::set_decimal_raw(chunk.data[0], 0, int64_t{12345});   // 1.2345
    tsl::set_decimal_raw(chunk.data[0], 1, int64_t{-12345});  // -1.2345
    chunk.data[0].set_null(2, true);

    auto batch = chunk_to_record_batch(res, chunk);
    INFO("error: " << batch.error().what.c_str());
    REQUIRE_FALSE(batch.has_error());
    const auto& rb = *batch.value();
    REQUIRE(rb.schema()->field(0)->type()->id() == arrow::Type::DECIMAL128);
    const auto& declared = static_cast<const arrow::Decimal128Type&>(*rb.schema()->field(0)->type());
    REQUIRE(declared.precision() == 18);
    REQUIRE(declared.scale() == 4);
    const auto& values = static_cast<const arrow::Decimal128Array&>(*rb.column(0));
    REQUIRE(values.FormatValue(0) == "1.2345");
    REQUIRE(values.FormatValue(1) == "-1.2345");
    REQUIRE(values.IsNull(2));
    REQUIRE(rb.ValidateFull().ok());
}

TEST_CASE("chunk_to_record_batch: a UHUGEINT column is refused before any array is built") {
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res, {{"wide", logical_type::UHUGEINT}});
    data_chunk_t chunk(res, types, 1);

    auto batch = chunk_to_record_batch(res, chunk);

    REQUIRE(batch.has_error());
    REQUIRE(batch.error().type == core::error_code_t::unimplemented_yet);
    REQUIRE(std::string_view{batch.error().what.c_str()}.find("wide") != std::string_view::npos);
}

TEST_CASE("chunk_to_record_batch: flat named scalar columns become a RecordBatch with the same values") {
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res, {{"id", logical_type::BIGINT}, {"name", logical_type::TEXT}});
    data_chunk_t chunk(res, types, 3);
    chunk.set_cardinality(3);
    for (int64_t r = 0; r < 3; ++r) {
        chunk.set_value(0, static_cast<uint64_t>(r), r);
        chunk.set_value(1, static_cast<uint64_t>(r), std::string_view{std::string{"row_"} + std::to_string(r)});
    }
    chunk.data[1].set_null(2, true);

    auto batch = chunk_to_record_batch(res, chunk);
    REQUIRE_FALSE(batch.has_error());
    const auto& rb = *batch.value();
    REQUIRE(rb.num_rows() == 3);
    REQUIRE(rb.num_columns() == 2);
    REQUIRE(rb.schema()->field(0)->name() == "id");
    REQUIRE(static_cast<const arrow::Int64Array&>(*rb.column(0)).Value(2) == 2);
    const auto& names = static_cast<const arrow::StringArray&>(*rb.column(1));
    REQUIRE(names.GetString(0) == "row_0");
    REQUIRE(names.IsNull(2));
}

TEST_CASE("chunk_to_record_batch: an NA column is a NullArray under a null-typed field") {
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res, {{"nothing", logical_type::NA}});
    data_chunk_t chunk(res, types, 2);
    chunk.set_cardinality(2);

    auto batch = chunk_to_record_batch(res, chunk);
    REQUIRE_FALSE(batch.has_error());
    REQUIRE(batch.value()->schema()->field(0)->type()->id() == arrow::Type::NA);
    REQUIRE(batch.value()->column(0)->length() == 2);
    REQUIRE(batch.value()->column(0)->null_count() == 2);
}

TEST_CASE("chunk_to_record_batch: a LIST column is an error, not a NullArray") {
    auto* res = std::pmr::new_delete_resource();
    std::pmr::vector<complex_logical_type> types{res};
    types.emplace_back(complex_logical_type::create_list(complex_logical_type{logical_type::INTEGER}, "items"));
    data_chunk_t chunk(res, types, 1);

    auto batch = chunk_to_record_batch(res, chunk);
    REQUIRE(batch.has_error());
    REQUIRE(batch.error().type == core::error_code_t::unimplemented_yet);
    REQUIRE(std::string_view{batch.error().what.c_str()}.find("items") != std::string_view::npos);
}

TEST_CASE("chunk_to_record_batch: a STRUCT column is an error, not a NullArray") {
    auto* res = std::pmr::new_delete_resource();
    std::pmr::vector<complex_logical_type> inner(res);
    inner.emplace_back(logical_type::INTEGER, "x");
    std::pmr::vector<complex_logical_type> types{res};
    types.emplace_back(complex_logical_type::create_struct("", inner, "point"));
    data_chunk_t chunk(res, types, 1);

    auto batch = chunk_to_record_batch(res, chunk);
    REQUIRE(batch.has_error());
    REQUIRE(batch.error().type == core::error_code_t::unimplemented_yet);
}

TEST_CASE("chunk_to_record_batch: an ARRAY column is an error, not a NullArray") {
    auto* res = std::pmr::new_delete_resource();
    std::pmr::vector<complex_logical_type> types{res};
    types.emplace_back(complex_logical_type::create_array(complex_logical_type{logical_type::DOUBLE}, 2, "coords"));
    data_chunk_t chunk(res, types, 1);

    auto batch = chunk_to_record_batch(res, chunk);
    REQUIRE(batch.has_error());
    REQUIRE(batch.error().type == core::error_code_t::unimplemented_yet);
}

TEST_CASE("chunk_to_file_batch: a column without a name is undefined_column") {
    // The wire names an unnamed column ?column? (the case above); a file must
    // carry a written name, so the file batch refuses it.
    auto* res = std::pmr::new_delete_resource();
    std::pmr::vector<complex_logical_type> types{res};
    types.emplace_back(logical_type::INTEGER);
    data_chunk_t chunk(res, types, 1);
    chunk.set_cardinality(1);
    chunk.set_value(0, 0, int32_t{1});

    auto batch = chunk_to_file_batch(res, chunk);
    REQUIRE(batch.has_error());
    REQUIRE(batch.error().type == core::error_code_t::undefined_column);
}

TEST_CASE("chunk_to_record_batch: the error message lives on the caller's resource") {
    std::pmr::monotonic_buffer_resource arena{std::pmr::new_delete_resource()};
    std::pmr::vector<complex_logical_type> types{&arena};
    types.emplace_back(logical_type::UHUGEINT); // no Arrow carrier: the refusal
    data_chunk_t chunk(&arena, types, 1);

    auto batch = chunk_to_record_batch(&arena, chunk);
    REQUIRE(batch.has_error());
    REQUIRE(batch.error().what.get_allocator().resource() == &arena);
}

// The numeric and bool columns go through otterbrix's exporter in one pass and are merged back
// between the columns this file builds itself; every value, every NULL and the column order
// must come out as the builders would have written them.
TEST_CASE("chunk_to_record_batch: natively exported columns keep their values NULLs and order") {
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res,
                             {{"flag", logical_type::BOOLEAN},
                              {"i8", logical_type::TINYINT},
                              {"label", logical_type::TEXT},
                              {"i16", logical_type::SMALLINT},
                              {"i32", logical_type::INTEGER},
                              {"i64", logical_type::BIGINT},
                              {"u8", logical_type::UTINYINT},
                              {"u16", logical_type::USMALLINT},
                              {"u32", logical_type::UINTEGER},
                              {"u64", logical_type::UBIGINT},
                              {"f32", logical_type::FLOAT},
                              {"f64", logical_type::DOUBLE}});
    constexpr uint64_t rows = 1024;
    data_chunk_t chunk(res, types, rows);
    chunk.set_cardinality(rows);
    for (uint64_t r = 0; r < rows; ++r) {
        if (r % 5 == 0) {
            for (uint64_t c = 0; c < types.size(); ++c) {
                chunk.data[c].set_null(r, true);
            }
            continue;
        }
        chunk.set_value(0, r, r % 2 == 0);
        chunk.set_value(1, r, static_cast<int8_t>(r % 100));
        chunk.set_value(2, r, std::string_view{std::string{"l"} + std::to_string(r)});
        chunk.set_value(3, r, static_cast<int16_t>(r));
        chunk.set_value(4, r, static_cast<int32_t>(r) * -3);
        chunk.set_value(5, r, static_cast<int64_t>(r) << 33);
        chunk.set_value(6, r, static_cast<uint8_t>(r % 200));
        chunk.set_value(7, r, static_cast<uint16_t>(r * 7));
        chunk.set_value(8, r, static_cast<uint32_t>(r) * 100000u);
        chunk.set_value(9, r, static_cast<uint64_t>(r) << 40);
        chunk.set_value(10, r, static_cast<float>(r) / 4.0f);
        chunk.set_value(11, r, static_cast<double>(r) / 8.0);
    }

    auto batch = chunk_to_record_batch(res, chunk);
    REQUIRE_FALSE(batch.has_error());
    const auto& rb = *batch.value();
    REQUIRE(rb.num_rows() == static_cast<int64_t>(rows));
    REQUIRE(rb.num_columns() == static_cast<int>(types.size()));
    REQUIRE(rb.ValidateFull().ok());

    const std::vector<std::shared_ptr<arrow::DataType>> expected{arrow::boolean(), arrow::int8(),   arrow::utf8(),
                                                                 arrow::int16(),   arrow::int32(),  arrow::int64(),
                                                                 arrow::uint8(),   arrow::uint16(), arrow::uint32(),
                                                                 arrow::uint64(),  arrow::float32(), arrow::float64()};
    for (int c = 0; c < rb.num_columns(); ++c) {
        INFO("column " << c);
        CHECK(rb.column(c)->type()->Equals(*expected[static_cast<size_t>(c)]));
        CHECK(rb.schema()->field(c)->type()->Equals(*expected[static_cast<size_t>(c)]));
        CHECK(rb.column(c)->null_count() == static_cast<int64_t>((rows + 4) / 5));
    }

    for (int64_t r = 0; r < static_cast<int64_t>(rows); ++r) {
        INFO("row " << r);
        if (r % 5 == 0) {
            for (int c = 0; c < rb.num_columns(); ++c) {
                CHECK(rb.column(c)->IsNull(r));
            }
            continue;
        }
        const auto u = static_cast<uint64_t>(r);
        CHECK(static_cast<const arrow::BooleanArray&>(*rb.column(0)).Value(r) == (r % 2 == 0));
        CHECK(static_cast<const arrow::Int8Array&>(*rb.column(1)).Value(r) == static_cast<int8_t>(r % 100));
        CHECK(static_cast<const arrow::StringArray&>(*rb.column(2)).GetString(r) == "l" + std::to_string(r));
        CHECK(static_cast<const arrow::Int16Array&>(*rb.column(3)).Value(r) == static_cast<int16_t>(r));
        CHECK(static_cast<const arrow::Int32Array&>(*rb.column(4)).Value(r) == static_cast<int32_t>(r) * -3);
        CHECK(static_cast<const arrow::Int64Array&>(*rb.column(5)).Value(r) == static_cast<int64_t>(r) << 33);
        CHECK(static_cast<const arrow::UInt8Array&>(*rb.column(6)).Value(r) == static_cast<uint8_t>(r % 200));
        CHECK(static_cast<const arrow::UInt16Array&>(*rb.column(7)).Value(r) == static_cast<uint16_t>(u * 7));
        CHECK(static_cast<const arrow::UInt32Array&>(*rb.column(8)).Value(r) == static_cast<uint32_t>(u) * 100000u);
        CHECK(static_cast<const arrow::UInt64Array&>(*rb.column(9)).Value(r) == u << 40);
        CHECK(static_cast<const arrow::FloatArray&>(*rb.column(10)).Value(r) == static_cast<float>(r) / 4.0f);
        CHECK(static_cast<const arrow::DoubleArray&>(*rb.column(11)).Value(r) == static_cast<double>(r) / 8.0);
    }
}

TEST_CASE("chunk_to_record_batch: an empty chunk of natively exported columns is an empty batch") {
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res, {{"id", logical_type::BIGINT}, {"flag", logical_type::BOOLEAN}});
    data_chunk_t chunk(res, types, 0);

    auto batch = chunk_to_record_batch(res, chunk);
    REQUIRE_FALSE(batch.has_error());
    REQUIRE(batch.value()->num_rows() == 0);
    REQUIRE(batch.value()->num_columns() == 2);
    REQUIRE(batch.value()->column(0)->type()->Equals(*arrow::int64()));
}

TEST_CASE("to_arrow_schema(vec): temporal columns map to the Arrow types otterbrix's exporter writes") {
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res,
                             {{"day", logical_type::DATE},
                              {"clock", logical_type::TIME},
                              {"at", logical_type::TIMESTAMP},
                              {"at_utc", logical_type::TIMESTAMP_TZ}});
    auto schema = to_arrow_schema(res, types);
    REQUIRE_FALSE(schema.has_error());
    CHECK(schema.value()->field(0)->type()->Equals(*arrow::date32()));
    CHECK(schema.value()->field(1)->type()->Equals(*arrow::time64(arrow::TimeUnit::MICRO)));
    CHECK(schema.value()->field(2)->type()->Equals(*arrow::timestamp(arrow::TimeUnit::MICRO)));
    CHECK(schema.value()->field(3)->type()->Equals(*arrow::timestamp(arrow::TimeUnit::MICRO, "UTC")));
}

TEST_CASE("chunk_to_record_batch: a DATE is written on Arrow's epoch and a STRING stays utf8") {
    // The engine counts days from 2000-01-01, Arrow's date32 from 1970-01-01: otterbrix's
    // exporter moves the value. 2022-01-08 is 8043 engine days and 19000 Arrow days.
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res, {{"day", logical_type::DATE}, {"name", logical_type::TEXT}});
    data_chunk_t chunk(res, types, 2);
    chunk.set_cardinality(2);
    chunk.set_value(0, 0, core::date::date_t{core::date::days{19000 - 10957}});
    chunk.set_value(1, 0, std::string_view{std::string{"first"}});
    chunk.data[0].set_null(1, true);
    chunk.data[1].set_null(1, true);

    auto batch = chunk_to_record_batch(res, chunk);
    INFO("error: " << (batch.has_error() ? batch.error().what.c_str() : ""));
    REQUIRE_FALSE(batch.has_error());
    const auto& rb = *batch.value();
    REQUIRE(rb.ValidateFull().ok());
    REQUIRE(rb.column(0)->type()->Equals(*arrow::date32()));
    CHECK(static_cast<const arrow::Date32Array&>(*rb.column(0)).Value(0) == 19000);
    CHECK(rb.column(0)->IsNull(1));
    REQUIRE(rb.column(1)->type()->Equals(*arrow::utf8()));
    CHECK(static_cast<const arrow::StringArray&>(*rb.column(1)).GetString(0) == "first");
    CHECK(rb.column(1)->IsNull(1));
}

TEST_CASE("chunk_to_record_batch: a UUID is arrow.uuid") {
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res, {{"id", logical_type::UUID}});
    data_chunk_t chunk(res, types, 2);
    chunk.set_cardinality(2);
    chunk.set_value(0, 0, absl::MakeUint128(0x0123456789abcdefULL, 0xfedcba9876543210ULL));
    chunk.data[0].set_null(1, true);

    auto batch = chunk_to_record_batch(res, chunk);
    INFO("error: " << (batch.has_error() ? batch.error().what.c_str() : ""));
    REQUIRE_FALSE(batch.has_error());
    const auto& rb = *batch.value();
    REQUIRE(rb.ValidateFull().ok());
    REQUIRE(rb.column(0)->type()->Equals(*arrow::extension::uuid()));
    CHECK(schema_of(types)->Equals(*rb.schema()));

    SECTION("as sixteen big-endian bytes") {
        const auto& storage = static_cast<const arrow::FixedSizeBinaryArray&>(
            *static_cast<const arrow::ExtensionArray&>(*rb.column(0)).storage());
        CHECK(storage.GetValue(0)[0] == 0x01);
        CHECK(storage.GetValue(0)[15] == 0x10);
        CHECK(storage.IsNull(1));
    }
    SECTION("uuid_to_text writes its text") {
        auto text = tsl::uuid_to_text(res, batch.value());
        REQUIRE_FALSE(text.has_error());
        REQUIRE(text.value()->ValidateFull().ok());
        REQUIRE(text.value()->schema()->field(0)->type()->Equals(*arrow::utf8()));
        const auto& ids = static_cast<const arrow::StringArray&>(*text.value()->column(0));
        CHECK(ids.GetString(0) == "01234567-89ab-cdef-fedc-ba9876543210");
        CHECK(ids.IsNull(1));
    }
    SECTION("uuid_to_text reaches a UUID in a sliced list") {
        // [[u, NULL], [u]] without its first row.
        auto offsets = arrow::Int32Builder{};
        REQUIRE(offsets.AppendValues({0, 1, 2}).ok());
        auto list = arrow::ListArray::FromArrays(**offsets.Finish(), *rb.column(0));
        REQUIRE(list.ok());
        auto sliced = (*list)->Slice(1);
        auto nested = arrow::RecordBatch::Make(arrow::schema({arrow::field("l", sliced->type())}), 1, {sliced});
        auto text = tsl::uuid_to_text(res, nested);
        REQUIRE_FALSE(text.has_error());
        REQUIRE(text.value()->ValidateFull().ok());
        const auto& lists = static_cast<const arrow::ListArray&>(*text.value()->column(0));
        REQUIRE(lists.value_type()->Equals(*arrow::utf8()));
        CHECK(lists.value_length(0) == 1);
        CHECK(lists.value_slice(0)->IsNull(0));
    }
    SECTION("uuid_to_text answers a batch without one as it is") {
        auto plain_types = named_types(res, {{"n", logical_type::BIGINT}});
        data_chunk_t plain(res, plain_types, 0);
        auto plain_batch = chunk_to_record_batch(res, plain);
        REQUIRE_FALSE(plain_batch.has_error());
        auto same = tsl::uuid_to_text(res, plain_batch.value());
        REQUIRE_FALSE(same.has_error());
        CHECK(same.value() == plain_batch.value());
    }
}

TEST_CASE("chunk_to_file_batch: strings are written by otterbrix's exporter as large_utf8") {
    auto* res = std::pmr::new_delete_resource();
    auto types = named_types(res, {{"id", logical_type::BIGINT}, {"name", logical_type::TEXT}});
    constexpr uint64_t rows = 1500;
    data_chunk_t chunk(res, types, rows);
    chunk.set_cardinality(rows);
    for (uint64_t r = 0; r < rows; ++r) {
        chunk.set_value(0, r, static_cast<int64_t>(r));
        if (r % 3 == 0) {
            chunk.data[1].set_null(r, true);
        } else {
            chunk.set_value(1, r, std::string_view{std::string{"name_"} + std::to_string(r)});
        }
    }

    auto batch = chunk_to_file_batch(res, chunk);
    INFO("error: " << (batch.has_error() ? batch.error().what.c_str() : ""));
    REQUIRE_FALSE(batch.has_error());
    const auto& rb = *batch.value();
    REQUIRE(rb.ValidateFull().ok());
    REQUIRE(rb.schema()->field(1)->type()->Equals(*arrow::large_utf8()));
    REQUIRE(rb.column(1)->type()->Equals(*arrow::large_utf8()));
    const auto& names = static_cast<const arrow::LargeStringArray&>(*rb.column(1));
    for (uint64_t r = 0; r < rows; r += 7) {
        const auto i = static_cast<int64_t>(r);
        CHECK(static_cast<const arrow::Int64Array&>(*rb.column(0)).Value(i) == i);
        if (r % 3 == 0) {
            CHECK(names.IsNull(i));
        } else {
            CHECK(names.GetString(i) == "name_" + std::to_string(r));
        }
    }
}
