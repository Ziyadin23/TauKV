package server

import "testing"

func init() {
	const (
		notInt   = "ERR(ERR value is not an integer or out of range)"
		overflow = "ERR(ERR increment or decrement would overflow)"
		notFloat = "ERR(ERR value is not a valid float)"
		nanOrInf = "ERR(ERR increment would produce NaN or Infinity)"
		maxInt   = "9223372036854775807"
		minInt   = "-9223372036854775808"
	)
	steps := []step{
		cmd("1", "INCR", "k"),
		cmd("2", "INCR", "k"),
		cmd("1", "DECR", "k"),
		cmd("11", "INCRBY", "k", "10"),
		cmd("-9", "DECRBY", "k", "20"),
		cmd("-4", "INCRBY", "k", "5"),
		cmd("-1", "DECRBY", "k", "-3"),
		cmd(`"-1"`, "GET", "k"),
		cmd("-1", "DECR", "kd"),
		cmd("-7", "DECRBY", "ke", "7"),
		cmd("OK", "SET", "k", maxInt),
		cmd(overflow, "INCR", "k"),
		cmd(overflow, "DECRBY", "k", "-1"),
		cmd("OK", "SET", "k", minInt),
		cmd(overflow, "DECR", "k"),
		cmd(overflow, "INCRBY", "k", "-1"),
		cmd("-1", "INCRBY", "k", maxInt),
		cmd("ERR(ERR decrement would overflow)", "DECRBY", "k", minInt),
		cmd(notInt, "INCRBY", "k", "9223372036854775808"),
		cmd("ERR(ERR wrong number of arguments for 'incr' command)", "INCR", "k", "1"),
		cmd("ERR(ERR wrong number of arguments for 'incrby' command)", "INCRBY", "k"),
	}
	for _, bad := range []string{"", "a", "1.5", " 1", "1 ", "+1", "01", "-0", "-", "1e3", "99999999999999999999"} {
		steps = append(steps,
			cmd(notInt, "INCRBY", "k2", bad),
			cmd(notInt, "DECRBY", "k2", bad),
			cmd("OK", "SET", "k3", bad),
			cmd(notInt, "INCR", "k3"),
		)
	}
	commandTables["counters"] = append(steps, cmd("0", "EXISTS", "k2"))

	float := []step{
		cmd(`"10.5"`, "INCRBYFLOAT", "k", "10.5"),
		cmd(`"10.6"`, "INCRBYFLOAT", "k", "0.1"),
		cmd(`"5.6"`, "INCRBYFLOAT", "k", "-5"),
		cmd("OK", "SET", "k", "5.0e3"),
		cmd(`"5200"`, "INCRBYFLOAT", "k", "2.0e2"),
		cmd(`"0.1"`, "INCRBYFLOAT", "ka", "0.1"),
		cmd(`"0.3"`, "INCRBYFLOAT", "ka", "0.2"),
		cmd(`"0"`, "INCRBYFLOAT", "ka", "-0.3"),
		cmd(`"0"`, "INCRBYFLOAT", "kb", "-0"),
		cmd(`"0"`, "INCRBYFLOAT", "kc", "-1e-30"),
		cmd(`"3.14"`, "INCRBYFLOAT", "kd", "+3.14"),
		cmd(`"19.14"`, "INCRBYFLOAT", "kd", "0x10"),
		cmd(`"100000000000000000000"`, "INCRBYFLOAT", "ke", "1e20"),
		cmd(`"3"`, "INCRBYFLOAT", "kf", "3."),
		cmd(`"3.5"`, "INCRBYFLOAT", "kf", ".5"),
		cmd(nanOrInf, "INCRBYFLOAT", "kf", "inf"),
		cmd(nanOrInf, "INCRBYFLOAT", "kf", "-Infinity"),
		cmd(`"3.5"`, "GET", "kf"),
		cmd("OK", "SET", "kg", "inf"),
		cmd(nanOrInf, "INCRBYFLOAT", "kg", "-inf"),
		cmd("4", "INCRBY", "kh", "4"),
		cmd(`"4.25"`, "INCRBYFLOAT", "kh", "0.25"),
		cmd("ERR(ERR value is not an integer or out of range)", "INCR", "kh"),
		cmd("ERR(ERR wrong number of arguments for 'incrbyfloat' command)", "INCRBYFLOAT", "k"),
	}
	for _, bad := range []string{"", "a", "nan", " 1", "1 ", "1,5", "1_000", "0b1", "1e", "--1", "1e99999", "1e-99999", "1e999999999999"} {
		float = append(float,
			cmd(notFloat, "INCRBYFLOAT", "k2", bad),
			cmd("OK", "SET", "k3", bad),
			cmd(notFloat, "INCRBYFLOAT", "k3", "1"),
		)
	}
	commandTables["float"] = append(float, cmd("0", "EXISTS", "k2"))
}

func TestCounterCommands(t *testing.T) { runTable(t, "counters") }

func TestIncrByFloat(t *testing.T) { runTable(t, "float") }
