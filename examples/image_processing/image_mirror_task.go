package main

import (
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"os"
	"path/filepath"
	"strings"

	"bitbucket.org/justdaile/atomic_queue"
)

type ImageMirrorTask struct {
	FilePath string
}

func (t ImageMirrorTask) Dispatch(ctx atomic_queue.ResourceContext[any]) chan any {
	out := make(chan any, 1)
	go func() {
		file, err := os.Open(t.FilePath)
		if err != nil {
			out <- fmt.Sprintf("Error opening %s: %v", t.FilePath, err)
			close(out)
			return
		}
		defer file.Close()
		img, format, err := image.Decode(file)
		if err != nil {
			out <- fmt.Sprintf("Error decoding %s: %v", t.FilePath, err)
			close(out)
			return
		}
		bounds := img.Bounds()
		mirrored := image.NewRGBA(bounds)
		for y := bounds.Min.Y; y < bounds.Max.Y; y++ {
			for x := bounds.Min.X; x < bounds.Max.X; x++ {
				mirrored.Set(bounds.Max.X-x-1, y, img.At(x, y))
			}
		}
		outPath := strings.TrimSuffix(t.FilePath, filepath.Ext(t.FilePath)) + "_mirrored" + filepath.Ext(t.FilePath)
		outFile, err := os.Create(outPath)
		if err != nil {
			out <- fmt.Sprintf("Error creating %s: %v", outPath, err)
			close(out)
			return
		}
		defer outFile.Close()
		switch format {
		case "jpeg":
			jpeg.Encode(outFile, mirrored, nil)
		case "png":
			png.Encode(outFile, mirrored)
		default:
			out <- fmt.Sprintf("Unsupported format: %s", format)
			close(out)
			return
		}
		out <- fmt.Sprintf("Processed mirrored: %s", filepath.Base(outPath))
		close(out)
	}()
	return out
}
