using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace Pz.Connector.BigQuery;

/// <summary>Turns the Storage Read API's Arrow into types pz can load. One <c>BYTES</c>, <c>TIME</c> or
/// <c>BIGNUMERIC</c> column otherwise fails the whole read with PZ0501, and the API has no way to cast.
/// The text forms are the ones pz uses for its own sources and BigQuery for its casts: base64, a time of
/// day, and digits. A <c>BIGNUMERIC</c> declared with at most 38 digits stays a number.</summary>
internal static class BqLoadableTypes
{
    private const int MaxDecimalPrecision = 38;

    public static Schema Convert(Schema schema) => new(schema.FieldsList.Select(Convert), schema.Metadata);

    /// <summary>The batch with every such column converted, at any depth. Other columns are shared with
    /// the original, which must not be disposed afterwards.</summary>
    public static RecordBatch Convert(RecordBatch batch)
    {
        var schema = Convert(batch.Schema);
        return batch.Schema.FieldsList.All(f => Loads(f.DataType))
            ? batch
            : new RecordBatch(schema, schema.FieldsList.Select((f, i) => Convert(batch.Column(i), f.DataType)), batch.Length);
    }

    private static bool Loads(IArrowType type) => type switch
    {
        ListType list => Loads(list.ValueDataType),
        StructType row => row.Fields.All(f => Loads(f.DataType)),
        BinaryType or Decimal256Type or Time64Type => false,
        _ => true,
    };

    private static Field Convert(Field field) =>
        Loads(field.DataType) ? field : new Field(field.Name, Convert(field.DataType), field.IsNullable, field.Metadata);

    private static IArrowType Convert(IArrowType type) => type switch
    {
        ListType list => new ListType(Convert(list.ValueField)),
        StructType row => new StructType(row.Fields.Select(Convert).ToList()),
        Decimal256Type { Precision: <= MaxDecimalPrecision } number => new Decimal128Type(number.Precision, number.Scale),
        _ => StringType.Default,
    };

    private static IArrowArray Convert(IArrowArray source, IArrowType to)
    {
        if (Loads(source.Data.DataType))
        {
            return source;
        }

        switch (source)
        {
            // Same offsets and nulls, converted children: both index their child by position, which a
            // converted child keeps.
            case ListArray:
                return Rebuild(source.Data, to, [((ListType)to).ValueDataType]);
            case StructArray:
                return Rebuild(source.Data, to, ((StructType)to).Fields.Select(f => f.DataType).ToList());
            case Decimal256Array wide when to is Decimal128Type number:
                var numbers = new Decimal128Array.Builder(number).Reserve(wide.Length);
                for (var i = 0; i < wide.Length; i++)
                {
                    // Little-endian two's complement: a value of at most 38 digits is all in the low half.
                    if (wide.IsNull(i)) { numbers.AppendNull(); } else { numbers.Append(wide.GetBytes(i)[..16]); }
                }

                return numbers.Build();
            default:
                var text = new StringArray.Builder().Reserve(source.Length);
                for (var i = 0; i < source.Length; i++)
                {
                    if (source.IsNull(i)) { text.AppendNull(); } else { text.Append(Text(source, i)); }
                }

                return text.Build();
        }
    }

    private static IArrowArray Rebuild(ArrayData data, IArrowType to, IReadOnlyList<IArrowType> children) =>
        ArrowArrayFactory.BuildArray(new ArrayData(to, data.Length, data.NullCount, data.Offset, data.Buffers,
            data.Children.Select((child, i) => Convert(ArrowArrayFactory.BuildArray(child), children[i]).Data)));

    private static string Text(IArrowArray source, int i) => source switch
    {
        BinaryArray bytes => System.Convert.ToBase64String(bytes.GetBytes(i)),
        Time64Array time => new TimeOnly(time.GetMicroSeconds(i)!.Value * TimeSpan.TicksPerMicrosecond).ToString("HH:mm:ss.FFFFFF", CultureInfo.InvariantCulture),
        Decimal256Array number => Trim(number.GetString(i)!),
        _ => throw new InvalidOperationException($"no text form for {source.Data.DataType.Name}"),
    };

    /// <summary>Without the zeros that pad a value out to the column's scale, as BigQuery prints it.</summary>
    private static string Trim(string digits) => digits.Contains('.') ? digits.TrimEnd('0').TrimEnd('.') : digits;
}
