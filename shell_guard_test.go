package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// allowedShellOrExec 显式登记确有必要保留的外部进程或容器内 shell 调用。
// 优先使用纯 Go。确有必要调用外部进程或 shell 时，在此登记并说明理由。
// 改用 Go 实现后删除对应条目。
var allowedShellOrExec = map[string]string{
	"internal/storagemigrate/space.go:spaceProbePod":   "无节点 SSH 权限的集群内通用 BusyBox 辅助 Pod 容量探测",
	"tools/kube-migrate-mover/main.go:serveConnection": "mTLS 双向认证后通过标准输入输出运行只读 rsync 模块",
	"tools/kube-migrate-mover/main.go:runSync":         "容器内 mover 目标端直接调用 rsync 执行增量/全量卷同步",
}

func TestGoFirstShellAndExecGuard(t *testing.T) {
	seen := make(map[string]bool)
	fset := token.NewFileSet()

	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			switch entry.Name() {
			case ".git", "bin", "records", "vendor":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		rel := filepath.ToSlash(path)
		execImports := map[string]bool{}
		for _, imp := range file.Imports {
			if unquoted, err := strconv.Unquote(imp.Path.Value); err == nil && unquoted == "os/exec" {
				name := "exec"
				if imp.Name != nil {
					name = imp.Name.Name
				}
				execImports[name] = true
			}
		}

		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			key := rel + ":" + fn.Name.Name
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				switch node := n.(type) {
				case *ast.CallExpr:
					if sel, ok := node.Fun.(*ast.SelectorExpr); ok {
						if pkg, ok := sel.X.(*ast.Ident); ok && execImports[pkg.Name] &&
							(sel.Sel.Name == "Command" || sel.Sel.Name == "CommandContext") {
							seen[key] = true
							if _, allowed := allowedShellOrExec[key]; !allowed {
								pos := fset.Position(node.Pos())
								t.Errorf("%s:%d: 未登记的外部进程调用 %s.%s（优先纯 Go，确有必要须登记到 shell_guard_test.go）",
									rel, pos.Line, pkg.Name, sel.Sel.Name)
							}
						}
					}
				case *ast.CompositeLit:
					if isShellInvocationSlice(node) {
						seen[key] = true
						if _, allowed := allowedShellOrExec[key]; !allowed {
							pos := fset.Position(node.Pos())
							t.Errorf("%s:%d: 未登记的 shell -c 调用（优先直接 argv 或纯 Go，确有必要须登记到 shell_guard_test.go）",
								rel, pos.Line)
						}
					}
				}
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk repository: %v", err)
	}

	for key := range allowedShellOrExec {
		if !seen[key] {
			t.Errorf("shell_guard_test.go 中存在过期白名单项 %s，请清理", key)
		}
	}
}

func isShellInvocationSlice(lit *ast.CompositeLit) bool {
	arr, ok := lit.Type.(*ast.ArrayType)
	if !ok || arr.Len != nil {
		return false
	}
	ident, ok := arr.Elt.(*ast.Ident)
	if !ok || ident.Name != "string" || len(lit.Elts) < 2 {
		return false
	}
	first, ok1 := stringLiteral(lit.Elts[0])
	second, ok2 := stringLiteral(lit.Elts[1])
	if !ok1 || !ok2 {
		return false
	}
	switch first {
	case "sh", "/bin/sh", "bash", "/bin/bash":
		return second == "-c" || second == "-lc" || second == "-ec"
	default:
		return false
	}
}

func stringLiteral(expr ast.Expr) (string, bool) {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	value, err := strconv.Unquote(lit.Value)
	if err != nil {
		return "", false
	}
	return value, true
}
