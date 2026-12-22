package idioms_test

import (
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"

	"github.com/blackbirdworks/semaphore/tools/lint/idioms"
)

func TestLoopWaitAnalyzer(t *testing.T) {
	t.Parallel()

	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, idioms.LoopWaitAnalyzer(), "loopwaitpkg")
}

func TestNoSleepAnalyzer(t *testing.T) {
	t.Parallel()

	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, idioms.NoSleepAnalyzer(), "nosleeppkg")
}

func TestGoRequireAnalyzer(t *testing.T) {
	t.Parallel()

	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, idioms.GoRequireAnalyzer(), "gorequirepkg")
}

func TestWallClockAnalyzer(t *testing.T) {
	t.Parallel()

	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, idioms.WallClockAnalyzer(), "github.com/blackbirdworks/semaphore/fakewall")
}

func TestErrTextAnalyzer(t *testing.T) {
	t.Parallel()

	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, idioms.ErrTextAnalyzer(), "errtextpkg")
}
