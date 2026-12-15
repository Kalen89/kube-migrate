package main

import (
	"strings"
	"testing"
)

func TestFinalManifestRejectsSameDeviceNestedMount(t *testing.T) {
	mounts := "12 3 0:4 / /mnt/volume\\040space rw - ext4 /dev/test rw\n" +
		"13 12 0:4 /other /mnt/volume\\040space/bind rw - ext4 /dev/test rw\n"
	err := checkMountTable(t.Context(), "/mnt/volume space", strings.NewReader(mounts))
	if err == nil || !strings.Contains(err.Error(), "nested mount") {
		t.Fatalf("nested bind mount was accepted: %v", err)
	}
	if err := checkMountTable(t.Context(), "/mnt/volume", strings.NewReader(mounts)); err != nil {
		t.Fatalf("treated a similarly named sibling as a nested mount: %v", err)
	}
}
