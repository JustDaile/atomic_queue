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

type ImageResizeTask struct {
	FilePath string
}

func (t ImageResizeTask) Dispatch(ctx atomic_queue.ResourceContext[any]) chan any {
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
		w, h := bounds.Dx()/2, bounds.Dy()/2
		resized := image.NewRGBA(image.Rect(0, 0, w, h))
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				resized.Set(x, y, img.At(x*2, y*2))
			}
		}
		outPath := strings.TrimSuffix(t.FilePath, filepath.Ext(t.FilePath)) + "_resized" + filepath.Ext(t.FilePath)
		outFile, err := os.Create(outPath)
		if err != nil {
			out <- fmt.Sprintf("Error creating %s: %v", outPath, err)
			close(out)
			return
		}
		defer outFile.Close()
		switch format {
		case "jpeg":
			jpeg.Encode(outFile, resized, nil)
		case "png":
			png.Encode(outFile, resized)
		default:
			out <- fmt.Sprintf("Unsupported format: %s", format)
			close(out)
			return
		}
		out <- fmt.Sprintf("Processed and resized: %s", filepath.Base(outPath))
		close(out)
	}()
	return out
}
