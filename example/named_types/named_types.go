//go:build example

package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"time"

	"github.com/hangxie/parquet-go/v3/marshal"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/reader"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/types"
	"github.com/hangxie/parquet-go/v3/writer"
)

// Each type below is defined from a built-in and writes, reads and renders as that built-in.
type (
	NamedBool    bool
	NamedInt32   int32
	NamedInt64   int64
	NamedFloat32 float32
	NamedFloat64 float64
	NamedString  string
)

type InnerMap struct {
	Map  map[NamedString]NamedInt32 `parquet:"name=Map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	List []NamedString              `parquet:"name=List, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=DECIMAL, valuescale=2, valueprecision=10"`
}

// NamedTypes is example/all_types' AllTypes with every built-in replaced by a named type.
type NamedTypes struct {
	Bool              NamedBool                  `parquet:"name=Bool, type=BOOLEAN, encoding=BIT_PACKED, compression=UNCOMPRESSED"`
	Int32             NamedInt32                 `parquet:"name=Int32, type=INT32, encoding=DELTA_BINARY_PACKED, compression=SNAPPY"`
	Int64             NamedInt64                 `parquet:"name=Int64, type=INT64, encoding=DELTA_BINARY_PACKED, compression=GZIP"`
	Int96             NamedString                `parquet:"name=Int96, type=INT96, compression=LZ4_RAW"`
	Float             NamedFloat32               `parquet:"name=Float, type=FLOAT, encoding=BYTE_STREAM_SPLIT, compression=ZSTD"`
	Float16Val        NamedString                `parquet:"name=Float16Val, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16, encoding=PLAIN, compression=BROTLI"`
	Double            NamedFloat64               `parquet:"name=Double, type=DOUBLE, encoding=BYTE_STREAM_SPLIT, compression=UNCOMPRESSED"`
	ByteArray         NamedString                `parquet:"name=ByteArray, type=BYTE_ARRAY, encoding=DELTA_LENGTH_BYTE_ARRAY, compression=SNAPPY"`
	Enum              NamedString                `parquet:"name=Enum, type=BYTE_ARRAY, convertedtype=ENUM, encoding=RLE_DICTIONARY, compression=GZIP"`
	Uuid              NamedString                `parquet:"name=Uuid, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID, encoding=PLAIN, compression=LZ4_RAW"`
	Json              NamedString                `parquet:"name=Json, type=BYTE_ARRAY, convertedtype=JSON, encoding=DELTA_BYTE_ARRAY, compression=ZSTD"`
	Bson              NamedString                `parquet:"name=Bson, type=BYTE_ARRAY, convertedtype=BSON, compression=BROTLI"`
	Json2             NamedString                `parquet:"name=Json2, type=BYTE_ARRAY, logicaltype=JSON, encoding=PLAIN, compression=UNCOMPRESSED"`
	Bson2             NamedString                `parquet:"name=Bson2, type=BYTE_ARRAY, logicaltype=BSON, encoding=DELTA_BYTE_ARRAY, compression=SNAPPY"`
	FixedLenByteArray NamedString                `parquet:"name=FixedLenByteArray, type=FIXED_LEN_BYTE_ARRAY, length=10, encoding=RLE_DICTIONARY, compression=LZ4_RAW"`
	String            NamedString                `parquet:"name=String, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY, compression=ZSTD"`
	String2           NamedString                `parquet:"name=String_2, type=BYTE_ARRAY, logicaltype=STRING, encoding=PLAIN, compression=BROTLI"`
	ConvertedInt8     NamedInt32                 `parquet:"name=Int_8, type=INT32, convertedtype=INT32, convertedtype=INT_8, encoding=PLAIN, compression=UNCOMPRESSED"`
	ConvertedInt16    NamedInt32                 `parquet:"name=Int_16, type=INT32, convertedtype=INT_16, encoding=PLAIN, compression=SNAPPY"`
	ConvertedInt32    NamedInt32                 `parquet:"name=Int_32, type=INT32, convertedtype=INT_32, encoding=RLE_DICTIONARY, compression=GZIP"`
	ConvertedInt64    NamedInt64                 `parquet:"name=Int_64, type=INT64, convertedtype=INT_64, encoding=RLE_DICTIONARY, compression=LZ4_RAW"`
	ConvertedUint8    NamedInt32                 `parquet:"name=Uint_8, type=INT32, convertedtype=UINT_8, encoding=PLAIN, compression=ZSTD"`
	ConvertedUint16   NamedInt32                 `parquet:"name=Uint_16, type=INT32, convertedtype=UINT_16, encoding=DELTA_BINARY_PACKED, compression=BROTLI"`
	ConvertedUint32   NamedInt32                 `parquet:"name=Uint_32, type=INT32, convertedtype=UINT_32, compression=UNCOMPRESSED"`
	ConvertedUint64   NamedInt64                 `parquet:"name=Uint_64, type=INT64, convertedtype=UINT_64, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	Int8Logical       NamedInt32                 `parquet:"name=Int8Logical, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=8, logicaltype.issigned=true"`
	Uint16Logical     NamedInt32                 `parquet:"name=Uint16Logical, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=16, logicaltype.issigned=false"`
	Date              NamedInt32                 `parquet:"name=Date, type=INT32, convertedtype=DATE, encoding=DELTA_BINARY_PACKED, compression=GZIP"`
	Date2             NamedInt32                 `parquet:"name=Date2, type=INT32, logicaltype=DATE, encoding=RLE_DICTIONARY, compression=LZ4_RAW"`
	TimeMillis        NamedInt32                 `parquet:"name=TimeMillis, type=INT32, convertedtype=TIME_MILLIS, encoding=DELTA_BINARY_PACKED, compression=ZSTD"`
	TimeMillis2       NamedInt32                 `parquet:"name=TimeMillis2, type=INT32, logicaltype=TIME, logicaltype.isadjustedtoutc=true, logicaltype.unit=MILLIS, encoding=RLE_DICTIONARY, compression=BROTLI"`
	TimeMicros        NamedInt64                 `parquet:"name=TimeMicros, type=INT64, convertedtype=TIME_MICROS, encoding=DELTA_BINARY_PACKED, compression=UNCOMPRESSED"`
	TimeMicros2       NamedInt64                 `parquet:"name=TimeMicros2, type=INT64, logicaltype=TIME, logicaltype.isadjustedtoutc=false, logicaltype.unit=MICROS, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	TimeNanos2        NamedInt64                 `parquet:"name=TimeNanos2, type=INT64, logicaltype=TIME, logicaltype.isadjustedtoutc=false, logicaltype.unit=NANOS, encoding=DELTA_BINARY_PACKED, compression=GZIP"`
	TimestampMillis   NamedInt64                 `parquet:"name=TimestampMillis, type=INT64, convertedtype=TIMESTAMP_MILLIS, encoding=DELTA_BINARY_PACKED, compression=LZ4_RAW"`
	TimestampMillis2  NamedInt64                 `parquet:"name=TimestampMillis2, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=true, logicaltype.unit=MILLIS, encoding=RLE_DICTIONARY, compression=ZSTD"`
	TimestampMicros   NamedInt64                 `parquet:"name=TimestampMicros, type=INT64, convertedtype=TIMESTAMP_MICROS, encoding=DELTA_BINARY_PACKED, compression=BROTLI"`
	TimestampMicros2  NamedInt64                 `parquet:"name=TimestampMicros2, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=false, logicaltype.unit=MICROS, encoding=RLE_DICTIONARY, compression=UNCOMPRESSED"`
	TimestampNanos2   NamedInt64                 `parquet:"name=TimestampNanos2, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=false, logicaltype.unit=NANOS, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	Interval          NamedString                `parquet:"name=Interval, type=FIXED_LEN_BYTE_ARRAY, convertedtype=INTERVAL, length=12, encoding=PLAIN, compression=GZIP"`
	Decimal1          NamedInt32                 `parquet:"name=Decimal1, type=INT32, convertedtype=DECIMAL, scale=2, precision=9, encoding=DELTA_BINARY_PACKED, compression=LZ4_RAW"`
	Decimal2          NamedInt64                 `parquet:"name=Decimal2, type=INT64, convertedtype=DECIMAL, scale=2, precision=18, encoding=DELTA_BINARY_PACKED, compression=ZSTD"`
	Decimal3          NamedString                `parquet:"name=Decimal3, type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=10, length=12, encoding=PLAIN, compression=BROTLI"`
	Decimal4          NamedString                `parquet:"name=Decimal4, type=BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=20, encoding=DELTA_LENGTH_BYTE_ARRAY, compression=UNCOMPRESSED"`
	Decimal5          NamedInt32                 `parquet:"name=decimal5, type=INT32, scale=2, precision=9, logicaltype=DECIMAL, logicaltype.precision=9, logicaltype.scale=2, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	DecimalPointer    *NamedString               `parquet:"name=DecimalPointer, type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=10, length=12, repetitiontype=OPTIONAL, encoding=RLE_DICTIONARY, compression=GZIP"`
	Map               map[NamedString]NamedInt32 `parquet:"name=Map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32, keyencoding=RLE_DICTIONARY, valueencoding=PLAIN, keycompression=LZ4_RAW, valuecompression=ZSTD"`
	List              []NamedString              `parquet:"name=List, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8, valuecompression=ZSTD"`
	Repeated          []NamedInt32               `parquet:"name=Repeated, type=INT32, repetitiontype=REPEATED, encoding=DELTA_BINARY_PACKED, compression=BROTLI"`
	NestedMap         map[NamedString]InnerMap   `parquet:"name=NestedMap, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, keycompression=UNCOMPRESSED, valuetype=STRUCT"`
	NestedList        []InnerMap                 `parquet:"name=NestedList, type=LIST, valuetype=STRUCT"`

	// New geospatial logical types
	Geometry  NamedString `parquet:"name=Geometry, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	Geography NamedString `parquet:"name=Geography, type=BYTE_ARRAY, logicaltype=GEOGRAPHY, logicaltype.crs=OGC:CRS84, logicaltype.algorithm=SPHERICAL"`

	// RFC 7946 geometry type fields (GEOMETRY)
	GeometryPoint              NamedString `parquet:"name=GeometryPoint, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryMultiPoint         NamedString `parquet:"name=GeometryMultiPoint, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryLineString         NamedString `parquet:"name=GeometryLineString, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryMultiLineString    NamedString `parquet:"name=GeometryMultiLineString, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryPolygon            NamedString `parquet:"name=GeometryPolygon, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryMultiPolygon       NamedString `parquet:"name=GeometryMultiPolygon, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`
	GeometryGeometryCollection NamedString `parquet:"name=GeometryGeometryCollection, type=BYTE_ARRAY, logicaltype=GEOMETRY, logicaltype.crs=OGC:CRS84"`

	// Note: VARIANT is a GROUP type with metadata and value binary fields per Parquet spec
	Variant any `parquet:"name=Variant, type=VARIANT, logicaltype=VARIANT, logicaltype.specification_version=1"`
}

// float32ToFloat16 converts a float32 into IEEE 754 binary16 (little-endian 2 bytes)
func float32ToFloat16(f float32) string {
	// Handle NaN/Inf explicitly
	if f != f { // NaN
		return string([]byte{0x00, 0x7e})
	}
	if f > 65504 { // max half
		return string([]byte{0x00, 0x7c})
	}
	if f < -65504 {
		return string([]byte{0x00, 0xfc})
	}
	bits := math.Float32bits(f)
	sign := uint16((bits >> 31) & 0x1)
	exp := int32((bits>>23)&0xff) - 127 + 15 // re-bias
	mant := uint32(bits & 0x7fffff)

	var half uint16
	if exp <= 0 {
		// subnormal or zero in half
		if exp < -10 {
			half = sign << 15 // zero
		} else {
			// add implicit leading 1 to mantissa
			mant = (mant | 0x800000) >> uint32(1-exp)
			// round to nearest
			mant = (mant + 0x1000) >> 13
			half = (sign << 15) | uint16(mant)
		}
	} else if exp >= 31 {
		// overflow -> inf
		half = (sign << 15) | (0x1f << 10)
	} else {
		// normalized: round the mantissa
		mant = mant + 0x1000
		if mant&0x800000 != 0 {
			// mant overflow -> adjust exp
			mant = 0
			exp++
			if exp >= 31 {
				half = (sign << 15) | (0x1f << 10)
				return string([]byte{byte(half), byte(half >> 8)})
			}
		}
		half = (sign << 15) | (uint16(exp) << 10) | uint16(mant>>13)
	}
	return string([]byte{byte(half), byte(half >> 8)})
}

func main() {
	ctx := context.Background()
	fw, err := local.NewLocalFileWriter("/tmp/named-types.parquet")
	if err != nil {
		fmt.Println("Can't create local file", err)
		return
	}

	pw, err := writer.NewParquetWriterWithContext(
		ctx, fw, new(NamedTypes),
		writer.WithRowGroupSize(128*1024*1024),
		writer.WithPageSize(8*1024),
		writer.WithCompressionCodec(parquet.CompressionCodec_SNAPPY),
		writer.WithDataPageVersion(2),
	)
	if err != nil {
		fmt.Println("Can't create parquet writer", err)
		return
	}
	decimals := []NamedInt32{0, 1, 22, 333, 4444, 0, -1, -22, -333, -4444}
	for i := range 10 {
		ts, _ := time.Parse("2006-01-02T15:04:05.000000Z", fmt.Sprintf("2022-01-01T%02d:%02d:%02d.%03d%03dZ", i, i, i, i, i))
		strI := fmt.Sprintf("%d", i)
		interval := make([]byte, 4)
		binary.LittleEndian.PutUint32(interval, uint32(i))
		jsonObj := map[string]int{
			strI: i,
		}
		jsonStr, _ := json.Marshal(jsonObj)
		// bson.Marshal(jsonObj), spelled out to keep the BSON driver out of go.mod
		bsonStr := []byte{0x0c, 0x00, 0x00, 0x00, 0x10, 0x30, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
		value := NamedTypes{
			Bool:              i%2 == 0,
			Int32:             NamedInt32(i),
			Int64:             NamedInt64(i),
			Int96:             NamedString(types.TimeToINT96(ts)),
			Float:             NamedFloat32(i) * 0.5,
			Double:            NamedFloat64(i) * 0.5,
			ByteArray:         NamedString(fmt.Sprintf("ByteArray-%d", i)),
			Enum:              NamedString(fmt.Sprintf("Enum-%d", i)),
			Uuid:              NamedString(bytes.Repeat([]byte{byte(i)}, 16)),
			Float16Val:        NamedString(float32ToFloat16(float32(i) + 0.5)),
			Json:              NamedString(jsonStr),
			Bson:              NamedString(bsonStr),
			Json2:             NamedString(jsonStr),
			Bson2:             NamedString(bsonStr),
			FixedLenByteArray: NamedString(fmt.Sprintf("Fixed-%04d", i)),
			String:            NamedString(fmt.Sprintf("UTF8-%d", i)),
			String2:           NamedString(fmt.Sprintf("String2-%d", i)),
			ConvertedInt8:     NamedInt32(i),
			ConvertedInt16:    NamedInt32(i),
			ConvertedInt32:    NamedInt32(i),
			ConvertedInt64:    NamedInt64(i),
			ConvertedUint8:    NamedInt32(i),
			ConvertedUint16:   NamedInt32(i),
			ConvertedUint32:   NamedInt32(i),
			ConvertedUint64:   NamedInt64(i),
			Date:              NamedInt32(i * -1000),
			Date2:             NamedInt32(i * 1000),
			TimeMillis:        NamedInt32(i) * 1_001,
			TimeMillis2:       NamedInt32(i) * 1_001,
			TimeMicros:        NamedInt64(i) * 1_000_001,
			TimeMicros2:       NamedInt64(i) * 1_000_001,
			TimeNanos2:        NamedInt64(i) * 1_000_000_001,
			TimestampMillis:   NamedInt64(i) + 1_640_995_200_000,
			TimestampMillis2:  NamedInt64(i) + 1_640_995_200_000,
			TimestampMicros:   NamedInt64(i) + 1_640_995_200_000_000,
			TimestampMicros2:  NamedInt64(i) + 1_640_995_200_000_000,
			TimestampNanos2:   NamedInt64(i) + 1_640_995_200_000_000_000,
			Interval:          NamedString(bytes.Repeat(interval, 3)),
			Int8Logical:       NamedInt32(i%128 - 64),
			Uint16Logical:     NamedInt32(i * 1000),
			Decimal1:          decimals[i],
			Decimal2:          NamedInt64(decimals[i]),
			Decimal3:          NamedString(types.StrIntToBinary(fmt.Sprintf("%0.2f", float32(decimals[i]/100.0)), "BigEndian", 12, true)),
			Decimal4:          NamedString(types.StrIntToBinary(fmt.Sprintf("%0.2f", float32(decimals[i]/100.0)), "BigEndian", 0, true)),
			Decimal5:          decimals[i],
			DecimalPointer:    nil,
			Map:               map[NamedString]NamedInt32{},
			List:              []NamedString{},
			Repeated:          []NamedInt32{},
			NestedMap:         map[NamedString]InnerMap{},
			NestedList:        []InnerMap{},
			Geometry:          NamedString(sampleGeometry(i)),
			Geography:         NamedString(sampleGeography(i)),
			// Populate all RFC 7946 geometry type fields
			GeometryPoint:           NamedString(wkbPoint(float64(i), float64(i)+0.5)),
			GeometryMultiPoint:      NamedString(wkbMultiPoint([][2]float64{{float64(i), float64(i) + 0.1}, {float64(i) + 1, float64(i) + 1}})),
			GeometryLineString:      NamedString(wkbLineString([][2]float64{{0, 0}, {float64(i), float64(i)}})),
			GeometryMultiLineString: NamedString(wkbMultiLineString([][][2]float64{{{0, 0}, {1, 1}}, {{2, 2}, {3, 3}}})),
			GeometryPolygon:         NamedString(wkbPolygon([][][2]float64{{{0, 0}, {float64(i), 0}, {float64(i), float64(i)}, {0, float64(i)}, {0, 0}}})),
			GeometryMultiPolygon: NamedString(wkbMultiPolygon([][][][2]float64{
				{{{0, 0}, {2, 0}, {2, 2}, {0, 2}, {0, 0}}},
				{{{3, 3}, {4, 3}, {4, 4}, {3, 4}, {3, 3}}},
			})),
			GeometryGeometryCollection: NamedString(wkbGeometryCollection([]string{
				wkbPoint(float64(i), float64(i)+0.25),
				wkbLineString([][2]float64{{0, 0}, {1, 1}}),
			})),
			Variant: map[string]any{
				"kind":   "Example",
				"number": int32(i),
			},
		}
		if i%2 == 0 {
			value.DecimalPointer = nil
		} else {
			value.DecimalPointer = &value.Decimal3
		}
		for j := range i {
			key := NamedString(fmt.Sprintf("Composite-%d", j))
			value.Map[key] = NamedInt32(j)
			value.List = append(value.List, key)
			value.Repeated = append(value.Repeated, NamedInt32(j))
			nested := InnerMap{
				Map:  map[NamedString]NamedInt32{},
				List: []NamedString{},
			}
			for k := range j {
				key := NamedString(fmt.Sprintf("Embedded-%d", k))
				nested.Map[key] = NamedInt32(k)
				nested.List = append(nested.List, NamedString(types.StrIntToBinary(fmt.Sprintf("%0.2f", float32(decimals[k]/100.0)), "BigEndian", 12, true)))
			}
			value.NestedMap[key] = nested
			value.NestedList = append(value.NestedList, nested)
		}

		if err = pw.WriteWithContext(ctx, value); err != nil {
			fmt.Println("Write error", err)
		}
	}
	if err = pw.WriteStopWithContext(ctx); err != nil {
		fmt.Println("WriteStop error", err)
		return
	}
	_ = fw.Close()

	///read
	fr, err := local.NewLocalFileReader("/tmp/named-types.parquet")
	if err != nil {
		log.Println("Can't open file")
		return
	}

	// Reading into the named struct, unlike all_types' schema-less read, keeps every value in its named type.
	pr, err := reader.NewParquetReaderWithContext(ctx, fr, new(NamedTypes), reader.WithNP(4))
	if err != nil {
		log.Println("Can't create parquet reader", err)
		return
	}

	res := make([]NamedTypes, pr.GetNumRows())
	if err = pr.ReadWithContext(ctx, &res); err != nil {
		log.Println("Can't read", err)
		return
	}

	// The named values render as the built-ins would: decimals, dates, times and timestamps included.
	jsonFriendly, err := marshal.ConvertToJSONFriendly(res, pr.SchemaHandler)
	if err != nil {
		log.Println("Can't to json", err)
		return
	}

	jsonBs, _ := json.Marshal(jsonFriendly)
	log.Println(string(jsonBs))

	_ = pr.ReadStop()
	_ = fr.Close()
}
