//go:build bundled && linux && (amd64 || arm64)

package toolassets

import "embed"

//go:embed data/image-helper-amd64.tar data/image-helper-arm64.tar
//go:embed data/image-mover-amd64.tar data/image-mover-arm64.tar
var embeddedHelpers embed.FS

func init() { helperFiles = embeddedHelpers }
