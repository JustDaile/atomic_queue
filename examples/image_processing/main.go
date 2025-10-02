package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"

	"bitbucket.org/justdaile/atomic_queue"
)

var dispatcher = atomic_queue.NewAtomicDispatcher[any, any](nil, 0)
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
	dispatcher.Queue.Enqueue(ImageResizeTask{FilePath: filePath})
	dispatcher.Queue.Enqueue(ImageGreyscaleTask{FilePath: filePath})
	dispatcher.Queue.Enqueue(ImageMirrorTask{FilePath: filePath})
	fmt.Fprintf(w, "Uploaded %s and queued for processing\n", header.Filename)
}

func main() {
	http.HandleFunc("/upload", uploadHandler)
	go dispatcher.Listen(results)
	go func() {
		for result := range results {
			fmt.Println(result)
		}
	}()
	fmt.Println("Image server running on :8080. POST images to /upload")
	http.ListenAndServe(":8080", nil)
}
