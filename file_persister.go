package main

import (
	"errors"
	"os"
	"path/filepath"
)

type FilePersister struct {
	path string
}

func NewFilePersister(path string) *FilePersister {
	return &FilePersister{
		path: path,
	}
}

func (p *FilePersister) Read() ([]byte, error) {
	_, err := os.Stat(p.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	return os.ReadFile(p.path)
}

func (p *FilePersister) Save(data []byte) error {
	dirPath := filepath.Dir(p.path)
	file, err := os.CreateTemp(dirPath, ".persister*")
	if err != nil {
		return err
	}
	var success bool
	defer func() {
		if !success {
			_ = os.Remove(file.Name())
		}
	}()
	_, err = file.Write(data)
	if err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err = file.Close(); err != nil {
		file.Close()
		return err
	}
	if err = os.Rename(file.Name(), p.path); err != nil {
		return err
	}
	success = true
	return nil
}
