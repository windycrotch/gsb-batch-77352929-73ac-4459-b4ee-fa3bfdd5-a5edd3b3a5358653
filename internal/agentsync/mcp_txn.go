package agentsync

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// mcpFileSnapshot captures a target file's state before a transaction so a
// later rollback can restore it byte-for-byte. An absent file records no data;
// rollback then deletes whatever the transaction created.
type mcpFileSnapshot struct {
	path    string
	existed bool
	data    []byte
	perm    os.FileMode
}

// mcpTargetPlan is the read-only planning result for one MCP target. Planning
// never writes: every rendered payload and validation decision is computed up
// front so a failure on a later target cannot leave earlier targets rewritten.
type mcpTargetPlan struct {
	target  MCPTarget
	result  TargetResult
	skipped bool

	// Change applies only when write is true.
	write bool
	// For an absent target, perm is the mode the new file should get.
	perm os.FileMode
	next []byte

	// pre is the pre-transaction snapshot of target.Path.
	pre mcpFileSnapshot

	// OpenCode can keep a managed block in opencode.jsonc that must be cleared
	// alongside the main file write.
	overlayPath string
	overlayPre  mcpFileSnapshot
	overlayNext []byte

	// dsh runs a host self-check after writing; its result cannot be known at
	// plan time. Every other target is fully decided during planning.
	dsh bool
}

// Test seams: tests override these to make a specific write fail and observe
// that the transaction rolls every earlier target back to its snapshot.
var (
	mcpWriteFileHook         func(path string, data []byte, perm os.FileMode) error
	mcpRestoreFileHook       func(path string, data []byte, perm os.FileMode) error
	mcpClearJSONCOverlayHook func(path string) error
)

func writeMCPFileAtomic(path string, data []byte, perm os.FileMode) error {
	if mcpWriteFileHook != nil {
		if err := mcpWriteFileHook(path, data, perm); err != nil {
			return err
		}
	}
	return writeFileAtomic(path, data, perm)
}

func restoreMCPFileAtomic(path string, data []byte, perm os.FileMode) error {
	if mcpRestoreFileHook != nil {
		if err := mcpRestoreFileHook(path, data, perm); err != nil {
			return err
		}
	}
	return writeFileAtomic(path, data, perm)
}

func snapshotMCPFile(path string) (mcpFileSnapshot, error) {
	snap := mcpFileSnapshot{path: path}
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return snap, nil
		}
		return snap, err
	}
	if info.IsDir() {
		return snap, fmt.Errorf("mcp target is a directory: %s", path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return snap, err
	}
	snap.existed = true
	snap.data = data
	snap.perm = info.Mode().Perm()
	return snap, nil
}

func (snap mcpFileSnapshot) restore() error {
	if !snap.existed {
		if !pathExists(snap.path) {
			return nil
		}
		return os.Remove(snap.path)
	}
	return restoreMCPFileAtomic(snap.path, snap.data, snap.perm)
}

// planMCPTarget renders and validates everything needed to update one target
// without touching the filesystem. The returned plan is either directly
// reportable (check mode / no-op / blocked) or executable by applyMCPPlan.
func planMCPTarget(target MCPTarget, servers []mcpServer, opts Options, dropped []string) (mcpTargetPlan, error) {
	target = resolveMCPTarget(target)
	plan := mcpTargetPlan{target: target, dsh: target.Dialect == "dsh"}
	plan.result = TargetResult{Path: target.Path}
	if plan.dsh {
		return planDshMCPTarget(plan, servers, opts, dropped)
	}
	if target.Detect != "" && !pathExists(target.Detect) {
		plan.skipped = true
		plan.result.Status = "skipped"
		plan.result.Detail = "runtime not installed"
		return plan, nil
	}

	pre, err := snapshotMCPFile(target.Path)
	if err != nil {
		return plan, err
	}
	plan.pre = pre
	existing := pre.data

	// Missing canonical source during a preview only describes a future write.
	if servers == nil && opts.Check {
		if pre.existed {
			plan.result.Status = "replaceable"
			plan.result.Detail = formatFilteredDetail("would sync mcp config after creating canonical source", dropped)
		} else {
			plan.result.Status = "missing"
			plan.result.Detail = formatFilteredDetail("would create mcp config", dropped)
		}
		return plan, nil
	}

	next, err := applyMCPToFile(target, existing, servers)
	if err != nil {
		if isCrushRejected(err) {
			plan.result.Status = "blocked"
			plan.result.Detail = err.Error()
			return plan, nil
		}
		return plan, fmt.Errorf("apply mcp to %s: %w", target.Path, err)
	}

	existingServers, extractErr := extractMCPServers(target.Dialect, target.Format, existing)
	if extractErr != nil && target.Mode == "key" && len(existing) > 0 {
		return plan, fmt.Errorf("parse existing mcp config %s: %w", target.Path, extractErr)
	}
	nextServers, err := extractMCPServers(target.Dialect, target.Format, next)
	if err != nil {
		return plan, fmt.Errorf("parse rendered mcp config %s: %w", target.Path, err)
	}

	jsoncOverlay, jsoncPath, err := openCodeJSONCOverlay(target)
	if err != nil {
		return plan, err
	}
	matched := extractErr == nil && sameMCPServers(existingServers, nextServers) && !jsoncOverlay
	if matched && pre.existed {
		plan.result.Status = "ok"
		plan.result.Detail = formatFilteredDetail("mcp config", dropped)
		return plan, nil
	}

	if opts.Check {
		if pre.existed {
			plan.result.Status = "replaceable"
			detail := "would update mcp config"
			if jsoncOverlay {
				detail = "would update mcp config and clear opencode.jsonc mcp overlay"
			}
			plan.result.Detail = formatFilteredDetail(detail, dropped)
		} else {
			plan.result.Status = "missing"
			plan.result.Detail = formatFilteredDetail("would create mcp config", dropped)
		}
		return plan, nil
	}

	plan.write = true
	plan.next = next
	plan.perm = 0o644
	if target.Dialect == "pi" || target.Name == "antigravity" {
		plan.perm = 0o600
	}
	if pre.perm != 0 {
		plan.perm = pre.perm
	}
	if pre.existed {
		plan.result.Status = "replaced"
		plan.result.Detail = formatFilteredDetail("mcp config", dropped)
	} else {
		plan.result.Status = "created"
		plan.result.Detail = formatFilteredDetail("mcp config", dropped)
	}
	if jsoncOverlay {
		overlaySnap, err := snapshotMCPFile(jsoncPath)
		if err != nil {
			return plan, err
		}
		empty, err := jsonMarshalObject(map[string]any{})
		if err != nil {
			return plan, err
		}
		overlayNext, err := setTopLevelJSONKey(stripJSONC(overlaySnap.data), "mcp", empty)
		if err != nil {
			return plan, err
		}
		if len(overlayNext) > 0 && overlayNext[len(overlayNext)-1] != '\n' {
			overlayNext = append(overlayNext, '\n')
		}
		plan.overlayPath = jsoncPath
		plan.overlayPre = overlaySnap
		plan.overlayNext = overlayNext
		plan.result.Detail = formatFilteredDetail("mcp config; cleared opencode.jsonc mcp overlay", dropped)
	}
	return plan, nil
}

// planDshMCPTarget contains the read-only half of the dsh sync path. The
// external dsh self-check still runs after the write inside applyMCPPlan.
func planDshMCPTarget(plan mcpTargetPlan, servers []mcpServer, opts Options, dropped []string) (mcpTargetPlan, error) {
	target := plan.target
	detail := func(base string) string { return formatFilteredDetail(base, dropped) }
	if target.Detect != "" && !pathExists(target.Detect) {
		plan.skipped = true
		plan.result.Status = "skipped"
		plan.result.Detail = "runtime not installed"
		return plan, nil
	}

	// Filter Codex bundled local servers, which cannot start in dsh.
	servers = filterServersForDialect(servers, "dsh")

	depProfiles := dshClientDepProfiles()
	if len(depProfiles) == 0 {
		profiles := dshProfileNames()
		hint := "dsh plugin --profile web add " + dshMCPClientName
		if len(profiles) > 0 && profiles[0] != "web" {
			hint = "dsh plugin --profile " + profiles[0] + " add " + dshMCPClientName
		}
		plan.result.Status = "blocked"
		plan.result.Detail = detail("dsh-mcp-client is not in any profile's dependencies; writing the patch would break dsh startup. Run first: " + hint)
		return plan, nil
	}

	block, err := renderDshPatchBlock(servers)
	if err != nil {
		plan.result.Status = "blocked"
		plan.result.Detail = detail(err.Error())
		return plan, nil
	}

	pre, err := snapshotMCPFile(target.Path)
	if err != nil {
		return plan, err
	}
	plan.pre = pre
	existing := pre.data
	next := spliceDshPatchBlock(existing, block)

	var warnings []string
	for _, name := range dshOutsideServerNames(next) {
		for _, srv := range servers {
			if srv.Name == name {
				warnings = append(warnings, name)
			}
		}
	}
	warnSuffix := ""
	if len(warnings) > 0 {
		warnSuffix = "; note: hand-written same-name server(s) outside the block (" + strings.Join(warnings, ", ") + ") will fail to load in the same scope; merge them into the canonical source and delete the hand-written entries if needed"
	}

	equal := false
	if s, e, ok := dshManagedSpan(existing); ok {
		equal = string(existing[s:e]) == string(block)
	}
	if equal && pre.existed {
		plan.result.Status = "ok"
		plan.result.Detail = detail("dsh cordis patch (managed block in sync)" + warnSuffix)
		return plan, nil
	}

	if opts.Check {
		if pre.existed {
			plan.result.Status = "replaceable"
			plan.result.Detail = detail("would update dsh cordis patch managed block" + warnSuffix)
		} else {
			plan.result.Status = "missing"
			plan.result.Detail = detail("would create dsh cordis patch" + warnSuffix)
		}
		return plan, nil
	}

	plan.write = true
	plan.next = next
	plan.perm = 0o600
	if pre.perm != 0 {
		plan.perm = pre.perm
	}
	if pre.existed {
		plan.result.Status = "replaced"
	} else {
		plan.result.Status = "created"
	}
	plan.result.Detail = detail("dsh cordis patch managed block" + warnSuffix)
	return plan, nil
}

// applyMCPPlan executes one planned change. A returned error means the write
// did not take effect; the caller is responsible for rolling back previously
// applied plans via rollbackMCPPlans.
func applyMCPPlan(plan *mcpTargetPlan) (string, error) {
	if !plan.write {
		return "", nil
	}
	// Reuse the bytes captured during planning instead of reading the target a
	// second time for the backup payload.
	backup, err := backupMCPFileSnapshot(plan.pre)
	if err != nil {
		return "", err
	}
	if err := writeMCPFileAtomic(plan.target.Path, plan.next, plan.perm); err != nil {
		return backup, err
	}
	if plan.overlayPath != "" {
		overlayBackup, err := backupMCPFileSnapshot(plan.overlayPre)
		if err != nil {
			return backup, err
		}
		if err := clearOpenCodeJSONCMCPFromPlan(plan); err != nil {
			return backup, err
		}
		if overlayBackup != "" && backup == "" {
			backup = overlayBackup
		}
	}
	if plan.dsh {
		if profile, ok := dshValidatePatchFunc(); !ok {
			restoreErr := rollbackMCPPlan(*plan)
			if restoreErr != nil {
				return backup, fmt.Errorf("dsh patch failed the dsh self-check after write, and rollback failed (backup at %s): %v", backup, restoreErr)
			}
			plan.result.Status = "blocked"
			plan.result.Detail = formatFilteredDetail("dsh self-check (dump-config) failed; rolled back from backup. Send the failure output for a fix", nil)
			return backup, errMCPPlanBlocked
		} else if profile != "" {
			plan.result.Detail = strings.Replace(plan.result.Detail,
				"dsh cordis patch managed block",
				"dsh cordis patch managed block (self-checked with the "+profile+" profile)", 1)
		}
	}
	return backup, nil
}

// backupMCPFileSnapshot records an existing regular-file snapshot in the
// active backup session without re-reading it from disk. Absent files have
// nothing to back up. This mirrors backupFile's payload/manifest contract but
// reuses the bytes the planning phase already loaded.
func backupMCPFileSnapshot(snap mcpFileSnapshot) (string, error) {
	if !snap.existed {
		return "", nil
	}
	stampDir, err := backupStampDir()
	if err != nil {
		return "", err
	}
	name, existing, err := backupPayloadName(stampDir, snap.path, "file")
	if err != nil {
		return "", err
	}
	dst := filepath.Join(stampDir, name)
	if existing {
		return dst, nil
	}
	if err := writeNewBackupFile(dst, snap.data, snap.perm); err != nil {
		return "", err
	}
	if err := recordBackupEntryAt(stampDir, snap.path, name, "file"); err != nil {
		return "", errors.Join(err, os.Remove(dst))
	}
	return dst, nil
}

// errMCPPlanBlocked marks a post-write validation block (currently the dsh
// self-check) whose target was already restored by applyMCPPlan.
var errMCPPlanBlocked = errors.New("mcp target blocked after write")

func clearOpenCodeJSONCMCPFromPlan(plan *mcpTargetPlan) error {
	overlayPerm := plan.overlayPre.perm
	if overlayPerm == 0 {
		overlayPerm = 0o644
	}
	if mcpClearJSONCOverlayHook != nil {
		if err := mcpClearJSONCOverlayHook(plan.overlayPath); err != nil {
			return err
		}
	}
	return writeMCPFileAtomic(plan.overlayPath, plan.overlayNext, overlayPerm)
}

// rollbackMCPPlan restores one plan's main file and its overlay to the
// pre-transaction snapshots.
func rollbackMCPPlan(plan mcpTargetPlan) error {
	var errs []error
	if plan.overlayPath != "" {
		if err := plan.overlayPre.restore(); err != nil {
			errs = append(errs, fmt.Errorf("restore overlay %s: %w", plan.overlayPath, err))
		}
	}
	if err := plan.pre.restore(); err != nil {
		errs = append(errs, fmt.Errorf("restore %s: %w", plan.target.Path, err))
	}
	return errors.Join(errs...)
}

// rollbackMCPPlans restores applied plans in reverse order. It never stops on
// the first failure: every target gets a restore attempt and all failures are
// reported together so a partial rollback cannot masquerade as success.
func rollbackMCPPlans(applied []mcpTargetPlan) error {
	var errs []error
	for i := len(applied) - 1; i >= 0; i-- {
		if err := rollbackMCPPlan(applied[i]); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
