module fswatcher-version-compatibility

go 1.27.0

require (
	github.com/gortexhq/fswatcher/v2 v2.1.1
	github.com/sgtdi/fswatcher v1.3.0
)

require golang.org/x/sys v0.50.0 // indirect

replace github.com/gortexhq/fswatcher/v2 => ../..
