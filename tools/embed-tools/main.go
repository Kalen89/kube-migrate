// Command embed-tools validates both platforms before staging release assets.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
)

func main() {
	images := flag.String("image-archive-dir", "bin/images", "Directory containing pinned helper image archives for both node architectures")
	fetch := flag.Bool("fetch-images", false, "Download pinned helper images and prepare archives on the build host")
	dockerHubMirror := flag.String("docker-hub-mirror", "", "Optional registry host for fetching pinned Docker Hub images")
	stampMover := flag.Bool("stamp-mover-images", false, "Validate and checksum locally built mover archives for both architectures")
	flag.Parse()
	var err error
	switch {
	case *fetch && *stampMover:
		err = errors.New("--fetch-images and --stamp-mover-images are mutually exclusive")
	case *fetch:
		err = fetchImages(context.Background(), *images, *dockerHubMirror)
	case *stampMover:
		err = stampMoverImages(*images)
	default:
		err = stageImages(*images, "internal/toolassets/data")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
