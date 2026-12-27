// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// An F# project (*.fsproj) and a Visual Basic project (*.vbproj) are MSBuild
// project files of the same form as a C# one: their packages are
// <PackageReference> elements. Until 0.30.4 only *.csproj was a manifest, so
// the dependencies of an F# or Visual Basic project were not inventoried,
// and so never scanned, unless the repository also had a packages.lock.json,
// a Directory.Packages.props or a packages.config.
func TestEveryDotNetProjectKindIsAManifest(t *testing.T) {
	const project = `<Project Sdk="Microsoft.NET.Sdk">
  <ItemGroup>
    <PackageReference Include="Dapper" Version="2.1.28" />
    <PackageReference Include="Serilog" Version="3.1.1" />
    <ProjectReference Include="..\Core\Core.fsproj" />
  </ItemGroup>
</Project>`
	dir := t.TempDir()
	for file, kind := range map[string]string{
		"App.csproj": "*.csproj",
		"App.fsproj": "*.fsproj",
		"App.vbproj": "*.vbproj",
	} {
		path := filepath.Join(dir, file)
		if err := os.WriteFile(path, []byte(project), 0o644); err != nil {
			t.Fatal(err)
		}
		if got, claimed := DeclaredKind(path, Options{}); !claimed || got != kind {
			t.Errorf("%s: declared kind %q (claimed %v), want %q", file, got, claimed, kind)
		}
		language, names, matched, err := Names(path)
		if err != nil || !matched || language != ".NET" {
			t.Errorf("%s: names read as language %q, matched %v, err %v; want .NET", file, language, matched, err)
		}
		if want := []string{"Dapper", "Serilog"}; !reflect.DeepEqual(names, want) {
			t.Errorf("%s: names %v, want %v (a project reference is no package)", file, names, want)
		}
		decl := NewWalk(dir, nil).Read(path, Options{})
		if !decl.Claimed || decl.Kind != kind || decl.Failure != nil {
			t.Fatalf("%s: Read: claimed %v as %q, failure %v", file, decl.Claimed, decl.Kind, decl.Failure)
		}
		got := map[string]string{}
		for _, d := range decl.Deps {
			if d.Manager != "nuget" {
				t.Errorf("%s: %s is filed under %q, want nuget", file, d.Name, d.Manager)
			}
			got[d.Name] = d.Version
		}
		if want := map[string]string{"Dapper": "2.1.28", "Serilog": "3.1.1"}; !reflect.DeepEqual(got, want) {
			t.Errorf("%s: versions %v, want %v", file, got, want)
		}
	}
	// What is no project file stays none.
	for _, file := range []string{"App.csproj.user", "fsproj", "notes.vbproj.txt", "App.proj"} {
		if kind, claimed := DeclaredKind(filepath.Join(dir, file), Options{}); claimed {
			t.Errorf("%s is claimed as %q; it is no project file", file, kind)
		}
	}
}
