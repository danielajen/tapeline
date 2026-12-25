package venue

import (
	"fmt"
	"strings"
	"testing"
)

// depthFrame builds a combined-stream depth update with n levels a side.
func depthFrame(n int) []byte {
	side := func(base int) string {
		levels := make([]string, n)
		for i := range levels {
			levels[i] = fmt.Sprintf(`["%d.%02d000000","0.%05d000"]`, base-i, i%100, 1250+i)
		}
		return strings.Join(levels, ",")
	}
	return []byte(`{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1766620800123,"s":"BTCUSDT","U":157,"u":160,"b":[` +
		side(64231) + `],"a":[` + side(64400) + `]}}`)
}

var tradeFrame = []byte(`{"stream":"btcusdt@trade","data":{"e":"trade","E":1766620800123,"s":"BTCUSDT","t":12345,"p":"64231.17000000","q":"0.01250000","T":1766620800120,"m":true,"M":true}}`)

func benchDecode(b *testing.B, raw []byte) {
	d := NewBinance([]string{"BTC-USD"}, 100)
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		if ev, err := d.Decode(raw, testNow); err != nil || len(ev) != 1 {
			b.Fatalf("Decode: %d events, %v", len(ev), err)
		}
	}
}

func BenchmarkBinanceDecodeDepth(b *testing.B) { benchDecode(b, depthFrame(20)) }
func BenchmarkBinanceDecodeTrade(b *testing.B) { benchDecode(b, tradeFrame) }
