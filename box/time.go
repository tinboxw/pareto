package box

import "time"

// TimeNowSs returns Unix time in seconds.
func TimeNowSs() uint64 { return uint64(time.Now().Unix()) }

// TimeNowMs returns Unix time in milliseconds.
func TimeNowMs() uint64 { return uint64(time.Now().UnixMilli()) }

// TimeNowUs returns Unix time in microseconds.
func TimeNowUs() uint64 { return uint64(time.Now().UnixMicro()) }

// TimeNowStr formats the local time to second precision.
func TimeNowStr() string { return time.Now().Format(time.DateTime) }

// TimeToStr formats Unix seconds and nanoseconds in local time.
func TimeToStr(sec, nsec int64) string { return time.Unix(sec, nsec).Format(time.DateTime) }

// TimeSecToStr formats Unix seconds in local time.
func TimeSecToStr(sec int64) string { return TimeToStr(sec, 0) }
