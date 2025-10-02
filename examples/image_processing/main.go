package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"bitbucket.org/justdaile/atomic_queue"
)

type ImageTaskResource struct {
	FilesProcessed *atomic.Int64
}

var sharedResource = ImageTaskResource{
	FilesProcessed: new(atomic.Int64),
}

var dispatcher = atomic_queue.NewAtomicDispatcher[ImageTaskResource, any](sharedResource, 3)
var results = make(chan any)

func uploadHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		fmt.Fprintln(w, "Only POST allowed")
		return
	}
	file, header, err := r.FormFile("image")
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprintln(w, "Error reading file:", err)
		return
	}
	defer file.Close()
	os.MkdirAll("uploads", 0755)
	filePath := filepath.Join("uploads", header.Filename)
	outFile, err := os.Create(filePath)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprintln(w, "Error saving file:", err)
		return
	}
	defer outFile.Close()
	io.Copy(outFile, file)
	dispatcher.Queue.Enqueue(ImageResizeTask{FilePath: filePath, Task: &Task{}})
	dispatcher.Queue.Enqueue(ImageGreyscaleTask{FilePath: filePath, Task: &Task{}})
	dispatcher.Queue.Enqueue(ImageMirrorTask{FilePath: filePath, Task: &Task{}})
	fmt.Fprintf(w, "Uploaded %s and queued for processing\n", header.Filename)
}

func main() {
	http.HandleFunc("/upload", uploadHandler)
	go dispatcher.Listen(results)
	go func() {
		for result := range results {
			if task, ok := result.(*Task); ok {
				fmt.Printf("Processed task %d - in %v\n", sharedResource.FilesProcessed.Load(), time.Since(task.StartTime))
			} else {
				fmt.Printf("Result: %v - total processed: %d\n", result, sharedResource.FilesProcessed.Load())
			}
		}
	}()
	fmt.Println("Image server running on :8080. POST images to /upload")
	http.ListenAndServe(":8080", nil)
}
