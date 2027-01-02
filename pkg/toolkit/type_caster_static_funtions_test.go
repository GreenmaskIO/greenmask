package toolkit

import (
	"bytes"
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUnixToTime_Nano(t *testing.T) {
	tests := []struct {
		name     string
		input    any
		expected time.Time
		wantErr  bool
	}{
		{
			name:     "positive timestamp with sub-second nanoseconds",
			input:    int64(1704164645123456789),
			expected: time.Date(2024, 1, 2, 3, 4, 5, 123456789, time.UTC),
		},
		{
			name:     "negative timestamp before epoch",
			input:    int64(-1500000000),
			expected: time.Date(1969, 12, 31, 23, 59, 58, 500000000, time.UTC),
		},
		{
			name:     "negative multi-year timestamp",
			input:    int64(-1704164645123456789),
			expected: time.Unix(-1704164645, -123456789).UTC(),
		},
		{
			name:     "zero epoch",
			input:    int64(0),
			expected: time.Unix(0, 0).UTC(),
		},
		{
			name:     "sub-second positive value",
			input:    int64(500000000),
			expected: time.Unix(0, 500000000).UTC(),
		},
		{
			name:     "nil value casts to epoch",
			input:    nil,
			expected: time.Unix(0, 0).UTC(),
		},
		{
			name:     "empty string casts to epoch",
			input:    "",
			expected: time.Unix(0, 0).UTC(),
		},
		{
			name:    "invalid string returns error",
			input:   "not-a-number",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := unixToTime(NanoUnixUnixName, tt.input)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expected.UTC(), got.UTC())
		})
	}

	t.Run("template FuncMap unixToTime nano", func(t *testing.T) {
		const layout = "2006-01-02 15:04:05.999999999 -0700 MST"
		expected := time.Date(2024, 1, 2, 3, 4, 5, 123456789, time.UTC)

		tmpl, err := template.New("test").Funcs(FuncMap()).Parse(`{{- . | unixToTime "nano" -}}`)
		require.NoError(t, err)

		var buf bytes.Buffer
		err = tmpl.Execute(&buf, int64(1704164645123456789))
		require.NoError(t, err)

		got, err := time.Parse(layout, buf.String())
		require.NoError(t, err)
		require.Equal(t, expected, got.UTC())
	})
}

func TestUnixNanoToTimeLikeCasts(t *testing.T) {
	driver, _ := GetDriverAndRecord(
		map[string]*RawValue{
			"int8_val": NewRawValue([]byte("1704197045123456789"), false),
		},
	)

	casts := []struct {
		name       string
		targetType string
		castFunc   TypeCastFunc
		microFunc  TypeCastFunc
	}{
		{
			name:       "UnixNanoToDate",
			targetType: "date",
			castFunc:   UnixNanoToDate,
			microFunc:  UnixMicroToDate,
		},
		{
			name:       "UnixNanoToTimestamp",
			targetType: "timestamp",
			castFunc:   UnixNanoToTimestamp,
			microFunc:  UnixMicroToTimestamp,
		},
		{
			name:       "UnixNanoToTimestampTz",
			targetType: "timestamptz",
			castFunc:   UnixNanoToTimestampTz,
			microFunc:  UnixMicroToTimestampTz,
		},
	}

	for _, c := range casts {
		t.Run(c.name+"/positive", func(t *testing.T) {
			want, err := driver.EncodeValueByTypeName(c.targetType, time.Unix(1704197045, 123456789), nil)
			require.NoError(t, err)

			got, err := c.castFunc(driver, []byte("1704197045123456789"))
			require.NoError(t, err)
			require.Equal(t, string(want), string(got))

			// Verify parity with the sibling microsecond cast on a microsecond-aligned value.
			microWant, err := c.microFunc(driver, []byte("1704197045123456"))
			require.NoError(t, err)
			nanoGot, err := c.castFunc(driver, []byte("1704197045123456000"))
			require.NoError(t, err)
			require.Equal(t, string(microWant), string(nanoGot))
		})

		t.Run(c.name+"/negative", func(t *testing.T) {
			want, err := driver.EncodeValueByTypeName(c.targetType, time.Unix(-1704197045, -123456789), nil)
			require.NoError(t, err)

			got, err := c.castFunc(driver, []byte("-1704197045123456789"))
			require.NoError(t, err)
			require.Equal(t, string(want), string(got))
		})

		t.Run(c.name+"/zero", func(t *testing.T) {
			want, err := driver.EncodeValueByTypeName(c.targetType, time.Unix(0, 0), nil)
			require.NoError(t, err)

			got, err := c.castFunc(driver, []byte("0"))
			require.NoError(t, err)
			require.Equal(t, string(want), string(got))
		})

		t.Run(c.name+"/empty_and_nil_preserve_epoch", func(t *testing.T) {
			want, err := driver.EncodeValueByTypeName(c.targetType, time.Unix(0, 0), nil)
			require.NoError(t, err)

			gotEmpty, err := c.castFunc(driver, []byte(""))
			require.NoError(t, err)
			require.Equal(t, string(want), string(gotEmpty))

			gotNil, err := c.castFunc(driver, nil)
			require.NoError(t, err)
			require.Equal(t, string(want), string(gotNil))
		})

		t.Run(c.name+"/invalid_input_error", func(t *testing.T) {
			_, err := c.castFunc(driver, []byte("not-a-number"))
			require.Error(t, err)
		})
	}
}

func TestTimestampTzToUnixNano(t *testing.T) {
	t.Run("CastFunctionsMap ValidateTypes accepts timestamptz and rejects date", func(t *testing.T) {
		def, ok := CastFunctionsMap["TimestampTzToUnixNano"]
		require.True(t, ok)
		require.True(t, def.ValidateTypes("timestamptz", "int8"))
		require.False(t, def.ValidateTypes("date", "int8"))
	})

	t.Run("NewTypeCaster accepts timestamptz and casts to nanoseconds", func(t *testing.T) {
		driver, _ := GetDriverAndRecord(
			map[string]*RawValue{
				"date_tstz": NewRawValue([]byte("2024-01-02 03:04:05.123456+00"), false),
				"int8_val":  NewRawValue([]byte("0"), false),
			},
		)

		tc, warns, err := NewTypeCaster(driver, "timestamptz", "int8", "TimestampTzToUnixNano")
		require.NoError(t, err)
		require.Empty(t, warns)
		require.NotNil(t, tc)

		got, err := tc.Cast(driver, []byte("2024-01-02 03:04:05.123456+00"))
		require.NoError(t, err)
		require.Equal(t, "1704164645123456000", string(got))
	})

	t.Run("NewTypeCaster rejects date input", func(t *testing.T) {
		driver, _ := GetDriverAndRecord(
			map[string]*RawValue{
				"date_date": NewRawValue([]byte("2024-01-02"), false),
				"int8_val":  NewRawValue([]byte("0"), false),
			},
		)

		tc, warns, err := NewTypeCaster(driver, "date", "int8", "TimestampTzToUnixNano")
		require.NoError(t, err)
		require.Nil(t, tc)
		require.True(t, warns.IsFatal())
		require.Equal(t, "unsupported input type for cast function", warns[0].Msg)
	})

	t.Run("DynamicParameter Init accepts timestamptz and rejects date", func(t *testing.T) {
		driver, record := GetDriverAndRecord(
			map[string]*RawValue{
				"int8_val":  NewRawValue([]byte("0"), false),
				"date_tstz": NewRawValue([]byte("2024-01-02 03:04:05.123456+00"), false),
				"date_date": NewRawValue([]byte("2024-01-02"), false),
			},
		)

		columnDef := MustNewParameterDefinition("column", "target column").
			SetIsColumn(
				NewColumnProperties().
					SetAllowedColumnTypes("int8"),
			)
		columnParam := NewStaticParameter(columnDef, driver, false)
		warns, err := columnParam.Init(nil, ParamsValue("int8_val"))
		require.NoError(t, err)
		require.Empty(t, warns)

		paramDef := MustNewParameterDefinition("min", "dynamic min").
			SetLinkParameter("column").
			SetDynamicMode(
				NewDynamicModeProperties().
					SetCompatibleTypes("int8"),
			)

		// timestamptz input should succeed and cast to Unix nanoseconds
		validParam := NewDynamicParameter(paramDef, driver)
		warns, err = validParam.Init(
			map[string]*StaticParameter{columnDef.Name: columnParam},
			&DynamicParamValue{
				Column: "date_tstz",
				CastTo: "TimestampTzToUnixNano",
			},
		)
		require.NoError(t, err)
		require.Empty(t, warns)
		validParam.SetRecord(record)

		var got int64
		err = validParam.Scan(&got)
		require.NoError(t, err)
		require.Equal(t, int64(1704164645123456000), got)

		// date input should be rejected
		invalidParam := NewDynamicParameter(paramDef, driver)
		warns, err = invalidParam.Init(
			map[string]*StaticParameter{columnDef.Name: columnParam},
			&DynamicParamValue{
				Column: "date_date",
				CastTo: "TimestampTzToUnixNano",
			},
		)
		require.NoError(t, err)
		require.True(t, warns.IsFatal())
		require.Equal(t, "type cast function has unsupported input or output types", warns[0].Msg)
	})
}

func TestDynamicParameter_CastTo_UnixNanoToTimestampTz(t *testing.T) {
	driver, record := GetDriverAndRecord(
		map[string]*RawValue{
			"date_tstz": NewRawValue([]byte("2024-01-02 03:04:05.123456+00"), false),
			"int8_val":  NewRawValue([]byte("1704164645123456789"), false),
		},
	)

	columnDef := MustNewParameterDefinition("column", "target column").
		SetIsColumn(
			NewColumnProperties().
				SetAllowedColumnTypes("timestamptz"),
		)
	columnParam := NewStaticParameter(columnDef, driver, false)
	warns, err := columnParam.Init(nil, ParamsValue("date_tstz"))
	require.NoError(t, err)
	require.Empty(t, warns)

	paramDef := MustNewParameterDefinition("min", "dynamic min").
		SetLinkParameter("column").
		SetDynamicMode(
			NewDynamicModeProperties().
				SetCompatibleTypes("timestamptz"),
		)

	dp := NewDynamicParameter(paramDef, driver)
	warns, err = dp.Init(
		map[string]*StaticParameter{columnDef.Name: columnParam},
		&DynamicParamValue{
			Column: "int8_val",
			CastTo: "UnixNanoToTimestampTz",
		},
	)
	require.NoError(t, err)
	require.Empty(t, warns)
	dp.SetRecord(record)

	var got time.Time
	err = dp.Scan(&got)
	require.NoError(t, err)
	require.Equal(t, time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC), got.UTC())
}

func TestUnixTimeConversions_SiblingUnitsUnchanged(t *testing.T) {
	gotSec, err := unixToTime(SecUnixUnixName, int64(1704164645))
	require.NoError(t, err)
	require.Equal(t, time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC), gotSec.UTC())

	gotMilli, err := unixToTime(MilliUnixUnixName, int64(1704164645123))
	require.NoError(t, err)
	require.Equal(t, time.Date(2024, 1, 2, 3, 4, 5, 123000000, time.UTC), gotMilli.UTC())

	gotMicro, err := unixToTime(MicroUnixUnixName, int64(1704164645123456))
	require.NoError(t, err)
	require.Equal(t, time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC), gotMicro.UTC())

	_, err = unixToTime("invalid", int64(0))
	require.Error(t, err)
}
