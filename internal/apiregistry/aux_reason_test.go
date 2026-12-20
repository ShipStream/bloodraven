package apiregistry

import (
	"go/constant"
	"go/types"
	"testing"

	"golang.org/x/tools/go/packages"

	"github.com/shipstream/bloodraven/internal/auxreason"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// TestAuxReasonCatalogMatchesAPI pins internal/auxreason's catalog to
// api/v1beta1's AuxAuthReason constants: every constant either declares,
// the same values, no more, no fewer. It also pins the catalog's lists to
// its own constants and the sidecar's wire constants to the catalog.
func TestAuxReasonCatalogMatchesAPI(t *testing.T) {
	a, _ := analysed(t)
	api := stringConsts(a.apiPackage(t), "AuxAuthReason")
	var catalogPkg *packages.Package
	packages.Visit(a.pkgs, nil, func(p *packages.Package) {
		if p.PkgPath == modulePath+"/internal/auxreason" && p.TypesInfo != nil {
			catalogPkg = p
		}
	})
	if catalogPkg == nil {
		t.Fatal("internal/auxreason was not loaded")
	}
	catalog := stringConsts(catalogPkg, "Reason")
	compareSets(t, "AuxAuthReason", api, catalog)

	listed := map[string]string{}
	for _, r := range auxreason.All {
		listed[string(r)] = string(r)
	}
	for v, name := range catalog {
		if _, ok := listed[v]; !ok {
			t.Errorf("internal/auxreason.%s = %q is not in All", name, v)
		}
	}
	if len(listed) != len(catalog) {
		t.Errorf("auxreason.All has %d values, the catalog declares %d", len(listed), len(catalog))
	}
	if len(sidecar.RejectReasons) != len(auxreason.Rejected) {
		t.Fatalf("sidecar.RejectReasons %v, auxreason.Rejected %v", sidecar.RejectReasons, auxreason.Rejected)
	}
	for i, r := range auxreason.Rejected {
		if sidecar.RejectReasons[i] != string(r) {
			t.Errorf("sidecar.RejectReasons[%d] = %q, the catalog %q", i, sidecar.RejectReasons[i], r)
		}
		if auxreason.Label(string(r)) != r {
			t.Errorf("Label(%q) = %q", r, auxreason.Label(string(r)))
		}
	}
	if auxreason.Label("something-new") != auxreason.Unknown {
		t.Error("an unknown reject reason is not labelled unknown")
	}
}

// stringConsts maps the values of p's string constants of the named type
// typeName to their names.
func stringConsts(p *packages.Package, typeName string) map[string]string {
	out := map[string]string{}
	scope := p.Types.Scope()
	for _, name := range scope.Names() {
		c, ok := scope.Lookup(name).(*types.Const)
		if !ok || c.Val().Kind() != constant.String {
			continue
		}
		if n, ok := c.Type().(*types.Named); ok && n.Obj().Name() == typeName {
			out[constant.StringVal(c.Val())] = name
		}
	}
	return out
}
