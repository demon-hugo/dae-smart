/*
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package cmd

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/daeuniverse/dae/component/nativeapi"
)

const validSmartGroupSource = "group {\n" +
	"    proxy {\n" +
	"        policy: smart\n" +
	"        smart_priority: 'A:1;B:0.5'\n" +
	"        smart_disabled: '^blocked$'\n" +
	"    }\n" +
	"}\n"

func writeGroupSource(t *testing.T, main, content string) string {
	t.Helper()
	path := filepath.Join(filepath.Dir(main), "config.d", groupSourceName)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestConfigValidateRejectsInvalidSmartGroupParameters(t *testing.T) {
	cases := map[string]string{
		"priority zero factor": "group {\n" +
			"    proxy {\n" +
			"        policy: smart\n" +
			"        smart_priority: 'A:0'\n" +
			"    }\n" +
			"}\n",
		"disabled bad regexp": "group {\n" +
			"    proxy {\n" +
			"        policy: smart\n" +
			"        smart_disabled: '['\n" +
			"    }\n" +
			"}\n",
		"smart options on non-smart policy": "group {\n" +
			"    proxy {\n" +
			"        policy: min\n" +
			"        smart_priority: 'A:1'\n" +
			"    }\n" +
			"}\n",
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			main, _ := newManagedTree(t)
			writeGroupSource(t, main, content)
			e := newFlowEditor(t, main, true, &fakeConfigOperations{})

			result, err := e.ValidateConfig(context.Background(), nativeapi.ConfigValidationRequest{
				Mode: "full",
			})
			if err != nil {
				t.Fatalf("ValidateConfig: %v", err)
			}
			if result.Valid {
				t.Fatalf("full validation accepted invalid smart group: %+v", result.Diagnostics)
			}
			if len(result.Diagnostics) == 0 {
				t.Fatal("invalid smart group produced no diagnostics")
			}
		})
	}

	t.Run("valid smart group", func(t *testing.T) {
		main, _ := newManagedTree(t)
		writeGroupSource(t, main, validSmartGroupSource)
		e := newFlowEditor(t, main, true, &fakeConfigOperations{})

		result, err := e.ValidateConfig(context.Background(), nativeapi.ConfigValidationRequest{
			Mode: "full",
		})
		if err != nil {
			t.Fatalf("ValidateConfig: %v", err)
		}
		if !result.Valid {
			t.Fatalf("valid smart group rejected: %+v", result.Diagnostics)
		}
	})
}

func TestConfigReplaceRejectsInvalidSmartGroupWithoutWriting(t *testing.T) {
	main, _ := newManagedTree(t)
	groupPath := writeGroupSource(t, main, validSmartGroupSource)
	ops := &fakeConfigOperations{}
	e := newFlowEditor(t, main, true, ops)
	target := flowSource(t, e, "config.d/"+groupSourceName)

	bad := "group {\n" +
		"    proxy {\n" +
		"        policy: smart\n" +
		"        smart_priority: 'A:0'\n" +
		"    }\n" +
		"}\n"
	_, err := e.ReplaceConfigSource(context.Background(), nativeapi.ReplaceConfigSourceRequest{
		SourceID: target.id,
		IfMatch:  rawSHA256(target.raw),
		Content:  bad,
	})
	apiErr := flowAPIError(t, err)
	if apiErr.Status != 422 || apiErr.Code != "unsupported_value" {
		t.Fatalf("got %d %s, want 422 unsupported_value", apiErr.Status, apiErr.Code)
	}
	if ops.calls != 0 {
		t.Fatalf("invalid smart group queued a reload: calls=%d", ops.calls)
	}
	got, readErr := os.ReadFile(groupPath)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(got) != validSmartGroupSource {
		t.Fatalf("invalid smart group changed the file:\n%s", got)
	}

	// A valid replacement still writes and queues the reload.
	next := "group {\n" +
		"    proxy {\n" +
		"        policy: smart\n" +
		"        smart_priority: 'A:2'\n" +
		"    }\n" +
		"}\n"
	_, err = e.ReplaceConfigSource(context.Background(), nativeapi.ReplaceConfigSourceRequest{
		SourceID: target.id,
		IfMatch:  rawSHA256(target.raw),
		Content:  next,
	})
	if err != nil {
		t.Fatalf("valid replacement rejected: %v", err)
	}
	if ops.calls != 1 {
		t.Fatalf("valid replacement queued %d reloads, want 1", ops.calls)
	}
	got, readErr = os.ReadFile(groupPath)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(got) != next {
		t.Fatalf("valid replacement not written:\n%s", got)
	}
}

func TestConfigOtherWriteEntrypointsRejectInvalidSmartGroup(t *testing.T) {
	main, _ := newManagedTree(t)
	badGroup := "group {\n" +
		"    proxy {\n" +
		"        policy: smart\n" +
		"        smart_priority: 'A:0'\n" +
		"    }\n" +
		"}\n"
	groupPath := writeGroupSource(t, main, badGroup)
	nodePath := filepath.Join(filepath.Dir(main), "config.d", nodeSourceName)
	nodeSource := "node {\n    mock-01: '" + mockLink + "'\n}\n"
	if err := os.WriteFile(nodePath, []byte(nodeSource), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("update node", func(t *testing.T) {
		ops := &fakeConfigOperations{}
		e := newFlowEditor(t, main, true, ops)
		index := nodeIndexWith(map[string]nodeRef{"n_mock": {Name: "mock-01", ProviderID: inlineProviderID}})
		_, err := e.UpdateNode(context.Background(), nativeapi.NodeUpdateRequest{
			NodeID: "n_mock",
			Name:   nodeStringPtr("mock-02"),
		}, index, nil)
		apiErr := flowAPIError(t, err)
		if apiErr.Status != 422 || apiErr.Code != "unsupported_value" {
			t.Fatalf("got %d %s, want 422 unsupported_value", apiErr.Status, apiErr.Code)
		}
		if ops.calls != 0 {
			t.Fatalf("UpdateNode queued %d reloads", ops.calls)
		}
		if got, _ := os.ReadFile(nodePath); string(got) != nodeSource {
			t.Fatalf("UpdateNode changed node source:\n%s", got)
		}
	})

	t.Run("delete node", func(t *testing.T) {
		ops := &fakeConfigOperations{}
		e := newFlowEditor(t, main, true, ops)
		index := nodeIndexWith(map[string]nodeRef{"n_mock": {Name: "mock-01", ProviderID: inlineProviderID}})
		_, err := e.DeleteNode(context.Background(), nativeapi.NodeDeleteRequest{NodeID: "n_mock"}, index, nil)
		apiErr := flowAPIError(t, err)
		if apiErr.Status != 422 || apiErr.Code != "unsupported_value" {
			t.Fatalf("got %d %s, want 422 unsupported_value", apiErr.Status, apiErr.Code)
		}
		if ops.calls != 0 {
			t.Fatalf("DeleteNode queued %d reloads", ops.calls)
		}
		if got, _ := os.ReadFile(nodePath); string(got) != nodeSource {
			t.Fatalf("DeleteNode changed node source:\n%s", got)
		}
	})

	t.Run("patch group config", func(t *testing.T) {
		ops := &fakeConfigOperations{}
		e := newFlowEditor(t, main, true, ops)
		all, err := e.loadSources()
		if err != nil {
			t.Fatal(err)
		}
		revision := e.sourceRevision(all)
		request := nativeapi.GroupConfigPatchRequest{
			IfMatch:        `"` + revision + `"`,
			IdempotencyKey: "bad-group-patch",
			Operations: []nativeapi.GroupConfigPatchOperation{{
				Op:    "replace",
				Path:  "/config/check_interval",
				Value: groupPatchJSON(60),
			}},
		}
		current := nativeapi.GroupConfigDocument{Config: nativeapi.GroupConfig{CheckInterval: intPointer(30)}}
		_, _, _, err = e.PatchGroupConfig(context.Background(), "proxy", current, revision, request, nil)
		apiErr := flowAPIError(t, err)
		if apiErr.Status != 422 || apiErr.Code != "unsupported_value" {
			t.Fatalf("got %d %s, want 422 unsupported_value", apiErr.Status, apiErr.Code)
		}
		if ops.calls != 0 {
			t.Fatalf("PatchGroupConfig queued %d reloads", ops.calls)
		}
		if got, _ := os.ReadFile(groupPath); string(got) != badGroup {
			t.Fatalf("PatchGroupConfig changed group source:\n%s", got)
		}
	})
}

func TestConfigNodeWriteRejectsInvalidSmartGroup(t *testing.T) {
	main, _ := newManagedTree(t)
	badGroup := "group {\n" +
		"    proxy {\n" +
		"        policy: smart\n" +
		"        smart_disabled: '['\n" +
		"    }\n" +
		"}\n"
	writeGroupSource(t, main, badGroup)
	nodePath := filepath.Join(filepath.Dir(main), "config.d", nodeSourceName)
	if err := os.WriteFile(nodePath, []byte("node {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ops := &fakeConfigOperations{}
	e := newFlowEditor(t, main, true, ops)

	_, err := e.CreateNode(context.Background(), nativeapi.NodeCreateRequest{
		Name: "mock-01",
		Link: mockLink,
	}, emptyNodeIndex, nil)
	apiErr := flowAPIError(t, err)
	if apiErr.Status != 422 || apiErr.Code != "unsupported_value" {
		t.Fatalf("got %d %s, want 422 unsupported_value", apiErr.Status, apiErr.Code)
	}
	if ops.calls != 0 {
		t.Fatalf("node write with invalid smart group queued a reload: calls=%d", ops.calls)
	}
	got, readErr := os.ReadFile(nodePath)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(got) != "node {}\n" {
		t.Fatalf("invalid candidate changed node source: %q", got)
	}
}
