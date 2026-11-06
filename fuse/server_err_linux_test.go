// Copyright 2026 the Go-FUSE Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package fuse

import (
	"errors"
	"io"
	"log"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v3/internal/testutil"
	"github.com/moby/sys/mountinfo"
)

// waitServed waits for done, which Serve closes when it returns.
func waitServed(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return")
	}
}

// TestServeReportsFatalReadError reads from a descriptor that cannot be
// read (the write end of a pipe), so reading fails with EBADF, which
// is neither an unmount nor a retry. Err must report it after Serve
// returns.
func TestServeReportsFatalReadError(t *testing.T) {
	var p [2]int
	if err := syscall.Pipe(p[:]); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { syscall.Close(p[0]) })

	d := &Dev{fd: p[1]}
	d.in.Major = _FUSE_KERNEL_VERSION
	d.in.Minor = _OUR_MINOR_VERSION
	d.out.Major = _FUSE_KERNEL_VERSION
	d.out.Minor = _OUR_MINOR_VERSION
	opts := &MountOptions{Logger: log.New(io.Discard, "", 0)}
	srv, err := NewServerFromDev(NewDefaultRawFileSystem(), d, nil, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Err(); err != nil {
		t.Fatalf("Err before Serve = %v, want nil", err)
	}

	done := make(chan struct{})
	go func() {
		srv.Serve()
		close(done)
	}()
	waitServed(t, done)
	if err := srv.Err(); !errors.Is(err, syscall.EBADF) {
		t.Fatalf("Err after a fatal read error = %v, want an error wrapping EBADF", err)
	}
}

// TestServeExternalUnmountReportsNoError unmounts the file system
// from outside the server, as an administrator would. That is a
// normal end, so Err stays nil.
func TestServeExternalUnmountReportsNoError(t *testing.T) {
	mnt := t.TempDir()
	srv, err := NewServer(&takeoverFS{id: 1}, mnt, &MountOptions{Debug: testutil.VerboseTest()})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		srv.Serve()
		close(done)
	}()
	if err := srv.WaitMount(); err != nil {
		t.Fatal(err)
	}
	if err := unmount(mnt); err != nil {
		t.Fatalf("unmount: %v", err)
	}
	waitServed(t, done)
	if err := srv.Err(); err != nil {
		t.Fatalf("Err after an unmount = %v, want nil", err)
	}
}

// TestNewServerUnmountsAfterSetupFailure makes the server setup fail
// after the mount is attached. NewServer must report that error and
// leave nothing mounted.
func TestNewServerUnmountsAfterSetupFailure(t *testing.T) {
	setupErr := errors.New("injected setup failure")
	orig := newServerFromDevFunc
	t.Cleanup(func() { newServerFromDevFunc = orig })
	newServerFromDevFunc = func(fs RawFileSystem, d *Dev, m *Mount, o *MountOptions) (*Server, error) {
		// NewServerFromDev owns d, also on failure.
		d.Close()
		return nil, setupErr
	}

	mnt := t.TempDir()
	srv, err := NewServer(NewDefaultRawFileSystem(), mnt, nil)
	if srv != nil || !errors.Is(err, setupErr) {
		t.Fatalf("NewServer = (%v, %v), want (nil, an error wrapping the setup error)", srv, err)
	}
	mounts, merr := mountinfo.GetMounts(mountinfo.SingleEntryFilter(mnt))
	if merr != nil {
		t.Fatal(merr)
	}
	if len(mounts) != 0 {
		unmount(mnt)
		t.Fatalf("%q is still mounted after NewServer failed", mnt)
	}
}
