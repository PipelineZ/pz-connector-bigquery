using Apache.Arrow;
using Apache.Arrow.Types;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.BigQuery.Tests;

public sealed class BqLoadableTypesTests
{
    private static RecordBatch Batch(params (string Name, IArrowArray Array)[] columns) => new(
        new Schema(columns.Select(c => new Field(c.Name, c.Array.Data.DataType, true)), null), columns.Select(c => c.Array), columns[0].Array.Length);

    private static BinaryArray Bytes(params byte[]?[] values)
    {
        var builder = new BinaryArray.Builder();
        foreach (var value in values)
        {
            if (value is null) { builder.AppendNull(); } else { builder.Append(value.AsSpan()); }
        }

        return builder.Build();
    }

    private static string?[] Text(IArrowArray array) => [.. Enumerable.Range(0, array.Length).Select(i => ((StringArray)array).GetString(i))];

    [Fact]
    public void Bytes_times_and_wide_numbers_become_text_and_nulls_stay_null()
    {
        var source = Batch(
            ("raw", Bytes([1, 2, 255], null, [])),
            ("t", new Time64Array.Builder(new Time64Type(TimeUnit.Microsecond)).Append(45_296_789_000).AppendNull().Append(86_399_999_999).Build()),
            ("n", new Decimal256Array.Builder(new Decimal256Type(76, 38)).Append("-1.5").AppendNull().Append("12345678901234567890123456789012345678").Build()));

        var batch = BqLoadableTypes.Convert(source);

        Assert.Equal(new string?[] { "AQL/", null, "" }, Text(batch.Column("raw")));
        Assert.Equal(new string?[] { "12:34:56.789", null, "23:59:59.999999" }, Text(batch.Column("t")));
        Assert.Equal(new string?[] { "-1.5", null, "12345678901234567890123456789012345678" }, Text(batch.Column("n")));
        Assert.Equal(BqLoadableTypes.Convert(source.Schema).FieldsList.Select(f => f.DataType.TypeId), batch.Schema.FieldsList.Select(f => f.DataType.TypeId));
    }

    [Fact]
    public void A_bignumeric_of_38_digits_stays_a_number()
    {
        var max = new string('9', 36) + ".99";
        var numbers = new Decimal256Array.Builder(new Decimal256Type(38, 2)).Append("-0.01").AppendNull().Append(max).Append("-" + max).Build();

        var converted = Assert.IsType<Decimal128Array>(BqLoadableTypes.Convert(Batch(("n", numbers))).Column(0));

        Assert.Equal(new string?[] { "-0.01", null, max, "-" + max }, Enumerable.Range(0, 4).Select(converted.GetString));
    }

    /// <summary>A slice, as a decoder may hand over, so offsets into the children are not zero.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void Arrays_and_structs_are_converted_inside(int skip)
    {
        var values = Bytes([1], [2], [3], null);
        var offsets = new ArrowBuffer.Builder<int>().AppendRange([0, 1, 1, 4]).Build();
        var list = new ListArray(new ListType(new Field("item", BinaryType.Default, true)), 3, offsets, values, ArrowBuffer.Empty);
        var row = new StructArray(new StructType([new Field("id", Int64Type.Default, true), new Field("raw", BinaryType.Default, true)]), 3,
            [new Int64Array.Builder().AppendRange([10, 11, 12]).Build(), Bytes([7], null, [9])], ArrowBuffer.Empty);

        var batch = BqLoadableTypes.Convert(Batch(("l", ArrowArrayFactory.Slice(list, skip, 3 - skip)), ("s", ArrowArrayFactory.Slice(row, skip, 3 - skip))));

        string?[][] lists = [["AQ=="], [], ["Ag==", "Aw==", null]];
        var l = (ListArray)batch.Column(0);
        Assert.Equal(lists.Skip(skip), Enumerable.Range(0, l.Length).Select(i => Text(l.GetSlicedValues(i))));
        var fields = ((StructArray)batch.Column(1)).Fields;
        Assert.Equal(new long?[] { 10, 11, 12 }.Skip(skip), (Int64Array)fields[0]);
        Assert.Equal(new[] { "Bw==", null, "CQ==" }.Skip(skip), Text(fields[1]));
    }

    [Fact]
    public void A_batch_pz_can_load_is_passed_through()
    {
        var batch = Batch(("id", new Int64Array.Builder().Append(1).Build()));
        Assert.Same(batch, BqLoadableTypes.Convert(batch));
    }

    [Fact]
    public void A_number_read_as_text_is_refused_as_a_cursor() =>
        Assert.Throws<PzConnectorException>(() => BqRowRestriction.Literal(new Decimal256Type(76, 38), "1.5", "c"));
}
