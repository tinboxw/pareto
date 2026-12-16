package senml

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

type TestVector struct {
	format Format
	binary bool
	value  string
}

var testVectors = []TestVector{
	{JSON, false, "W3siYm4iOiJkZXYxMjMiLCJidCI6LTQ1LjY3LCJidSI6ImRlZ0MiLCJidmVyIjo1LCJuIjoidGVtcCIsInUiOiJkZWdDIiwidCI6LTEsInV0IjoxMCwidiI6MjIuMSwicyI6MH0seyJuIjoicm9vbSIsInQiOi0xLCJ2cyI6ImtpdGNoZW4ifSx7Im4iOiJkYXRhIiwidmQiOiJhYmMifSx7Im4iOiJvayIsInZiIjp0cnVlfV0="},
	{CBOR, true, "hKohZmRldjEyMyL7wEbVwo9cKPYjZGRlZ0MgBQBkdGVtcAFkZGVnQwb7v/AAAAAAAAAH+0AkAAAAAAAAAvtANhmZmZmZmgX7AAAAAAAAAACjAGRyb29tBvu/8AAAAAAAAANna2l0Y2hlbqIAZGRhdGEIY2FiY6IAYm9rBPU="},
	{XML, false, "PHNlbnNtbCB4bWxucz0idXJuOmlldGY6cGFyYW1zOnhtbDpuczpzZW5tbCI+PHNlbm1sIGJuPSJkZXYxMjMiIGJ0PSItNDUuNjciIGJ1PSJkZWdDIiBidmVyPSI1IiBuPSJ0ZW1wIiB1PSJkZWdDIiB0PSItMSIgdXQ9IjEwIiB2PSIyMi4xIiBzPSIwIj48L3Nlbm1sPjxzZW5tbCBuPSJyb29tIiB0PSItMSIgdnM9ImtpdGNoZW4iPjwvc2VubWw+PHNlbm1sIG49ImRhdGEiIHZkPSJhYmMiPjwvc2VubWw+PHNlbm1sIG49Im9rIiB2Yj0idHJ1ZSI+PC9zZW5tbD48L3NlbnNtbD4="},
}

func TestEncode(t *testing.T) {
	value := 22.1
	sum := 0.0
	vb := true
	vs := "kitchen"
	vd := "abc"
	s := Pack{
		Records: []Record{
			{BaseName: "dev123",
				BaseTime:    -45.67,
				BaseUnit:    "degC",
				BaseVersion: 5,
				Value:       &value, Unit: "degC", Name: "temp", Time: -1.0, UpdateTime: 10.0, Sum: &sum},
			{StringValue: &vs, Name: "room", Time: -1.0},
			{OpaqueValue: &vd, Name: "data"},
			{BoolValue: &vb, Name: "ok"},
		},
	}

	for i, vector := range testVectors {
		dataOut, err := Encode(s, vector.format)
		if err != nil {
			t.Fail()
		}

		if vector.binary {
			fmt.Print("Test Encode " + strconv.Itoa(i) + " got: ")
			fmt.Println(dataOut)
		} else {
			fmt.Println("Test Encode " + strconv.Itoa(i) + " got: " + string(dataOut))
		}

		if base64.StdEncoding.EncodeToString(dataOut) != vector.value {
			t.Error("Failed Encode for format " + strconv.Itoa(i) + " got: " + base64.StdEncoding.EncodeToString(dataOut))
		}
	}
}

func TestDecode(t *testing.T) {
	for i, vector := range testVectors {
		fmt.Println("Doing TestDecode for vector", i)

		data, err := base64.StdEncoding.DecodeString(vector.value)
		if err != nil {
			t.Fail()
		}

		s, err := Decode(data, vector.format)
		if err != nil {
			t.Fail()
		}

		dataOut, err := Encode(s, JSON)
		if err != nil {
			t.Fail()
		}

		fmt.Println("Test Decode " + strconv.Itoa(i) + " got: " + string(dataOut))
	}
}

func TestNormalize(t *testing.T) {
	value := 22.1
	sum := 0.0
	vb := true
	vs := "kitchen"
	vd := "abc"
	s := Pack{
		Records: []Record{
			{BaseName: "dev123/",
				BaseTime:    897845.67,
				BaseUnit:    "degC",
				BaseVersion: 5,
				Value:       &value, Unit: "degC", Name: "temp", Time: -1.0, UpdateTime: 10.0, Sum: &sum},
			{StringValue: &vs, Name: "room", Time: -1.0},
			{OpaqueValue: &vd, Name: "data"},
			{BoolValue: &vb, Name: "ok"},
		},
	}

	p, err := Normalize(s)
	require.NoError(t, err)
	dataOut, err := Encode(p, JSON)
	require.NoError(t, err)
	require.JSONEq(t, `[
  {"bver":5,"n":"dev123/temp","u":"degC","t":897844.67,"ut":10,"v":22.1,"s":0},
  {"bver":5,"n":"dev123/room","u":"degC","t":897844.67,"vs":"kitchen"},
  {"bver":5,"n":"dev123/data","u":"degC","t":897845.67,"vd":"abc"},
  {"bver":5,"n":"dev123/ok","u":"degC","t":897845.67,"vb":true}
]`, string(dataOut))
}

func TestDecodeJSON(t *testing.T) {
	for _, tc := range []struct {
		name, data string
		valid      bool
	}{
		{"malformed", " foo ", false},
		{"object", " { \"n\":\"hi\" } ", false},
		{"BadInputNoValue", "  [ { \"n\":\"hi\" } ] ", false},
		{"InputNumericName", "  [ { \"n\":\"3a\", \"v\":1.0 } ] ", true},
		{"BadInputNumericName", "  [ { \"n\":\"-3b\", \"v\":1.0 } ] ", false},
		{"InputWeirdName", "  [ { \"n\":\"Az3-:./_\", \"v\":1.0 } ] ", true},
		{"BadInputWeirdName", "  [ { \"n\":\"A;b\", \"v\":1.0 } ] ", false},
		{"InputWeirdBaseName", "[ { \"bn\": \"a\" , \"n\":\"/b\" , \"v\":1.0} ] ", true},
		{"InputSumOnly", "[ { \"n\":\"a\", \"s\":1.0 } ] ", true},
		{"data", "[ { \"n\":\"a\", \"vd\": \"aGkgCg\" } ] ", true},
		{"boolean", "  [ { \"n\":\"a\", \"vb\": true } ] ", true},
		{"InputString", "  [ { \"n\":\"a\", \"vs\": \"Hi\" } ] ", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Decode([]byte(tc.data), JSON)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestBaseNameWithLeadingSlash(t *testing.T) {
	p, err := DecodeAndNormalize([]byte(`[{"bn":"/3h","n":"i","v":1.0}]`), JSON)
	require.NoError(t, err)
	require.Equal(t, "/3hi", p.Records[0].Name)
	_, err = Decode([]byte(`[{"bn":"-3h","n":"i","v":1.0}]`), JSON)
	require.ErrorIs(t, err, ErrBadChar)
}
