// SPDX-License-Identifier: AGPL-3.0-only
package smart

import (
	"net"
	"strings"

	"golang.org/x/net/idna"
	"golang.org/x/net/publicsuffix"
)

// Site identifies a registered domain and its optional cross-domain service.
// The explicit list is independently maintained. Hosted tenants stay separate.
func Site(host string) (registered, service string) {
	if strings.Contains(host, ":") {
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
	}
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	// Avoid net.ParseIP's IPv4/IPv6 parsing allocations for ordinary hostnames.
	if looksLikeIPLiteral(host) {
		if net.ParseIP(strings.Trim(host, "[]")) != nil {
			return "", ""
		}
	}
	if !isASCIILowerHostname(host) {
		var err error
		host, err = idna.Lookup.ToASCII(host)
		if err != nil || len(host) > 253 || !strings.Contains(host, ".") {
			return "", ""
		}
		for label := range strings.SplitSeq(host, ".") {
			if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
				return "", ""
			}
			for _, c := range label {
				if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
					return "", ""
				}
			}
		}
	}
	var err error
	registered, err = publicsuffix.EffectiveTLDPlusOne(host)
	if err != nil {
		return "", ""
	}
	service = registered
	// Match label boundaries directly, most specific first.
	for suffix := host; suffix != ""; {
		if group, ok := serviceDomains[suffix]; ok {
			return registered, group
		}
		_, suffix, _ = strings.Cut(suffix, ".")
	}
	return registered, service
}

func looksLikeIPLiteral(host string) bool {
	if host == "" {
		return false
	}
	if strings.IndexByte(host, ':') >= 0 || strings.Contains(host, "%") {
		return true
	}
	if !strings.Contains(host, ".") {
		return false
	}
	for i := 0; i < len(host); i++ {
		c := host[i]
		if (c < '0' || c > '9') && c != '.' && c != '[' && c != ']' {
			return false
		}
	}
	return true
}

// isASCIILowerHostname accepts the common already-normalized DNS name without
// paying for IDNA conversion or a second label validation pass.
func isASCIILowerHostname(host string) bool {
	if len(host) == 0 || len(host) > 253 || !strings.Contains(host, ".") {
		return false
	}
	labelLen := 0
	for i := 0; i < len(host); i++ {
		c := host[i]
		switch {
		case c == '.':
			if labelLen == 0 || labelLen > 63 || host[i-1] == '-' {
				return false
			}
			labelLen = 0
		case c >= 'a' && c <= 'z' || c >= '0' && c <= '9':
			labelLen++
		case c == '-':
			if labelLen == 0 {
				return false
			}
			labelLen++
		default:
			return false
		}
		if labelLen > 63 {
			return false
		}
	}
	return labelLen > 0 && labelLen <= 63 && host[len(host)-1] != '-'
}

var serviceDomains = buildServiceDomains()

func buildServiceDomains() map[string]string {
	domains := map[string]string{
		"gstatic.com": "service-google", "googleapis.com": "service-google", "recaptcha.net": "service-google",
		"youtube.com": "service-google", "googlevideo.com": "service-google",
		"microsoft.com": "service-microsoft", "microsoftonline.com": "service-microsoft", "live.com": "service-microsoft",
		"outlook.com": "service-microsoft", "office.com": "service-microsoft", "sharepoint.com": "service-microsoft",
		"chatgpt.com": "service-openai", "openai.com": "service-openai", "oaistatic.com": "service-openai", "oaiusercontent.com": "service-openai",
	}
	// Google's country domains follow google.<ccTLD> or google.com.<ccTLD>.
	// Keep the list explicit instead of wildcarding google.*; add every
	// domain Google actually operates so cross-domain sign-in and YouTube
	// playback share one site policy.
	for _, suffix := range strings.Fields(`
		com co.uk co.jp co.in co.kr co.nz co.za co.id co.th co.il co.ke co.ug co.tz
		co.zw co.zm co.bw co.ls co.ma co.ao co.mz co.vi co.cr co.ck co.nr
		de fr it es nl pl pt ru se no dk fi ch at be cz sk hu ro bg gr hr si rs
		lt lv ee lu is ie im gg je li sm ad al am az ba by md me mk ge kz uz
		ca mx br ar cl co.pe com.ar com.br com.mx com.co com.pe com.ve com.uy
		com.py com.bo com.ec com.gt com.sv com.hn com.ni com.pa com.do com.pr
		com.cu com.jm com.tt com.bs com.ht com.gy com.sr com.bz
		ae sa qa kw bh om jo lb sy iq eg ma dz tn ly sd ps
		com.eg com.sa com.ae com.qa com.kw com.bh com.om com.jo com.lb com.iq
		com.pk com.bd com.np com.lk com.mm com.kh com.la com.bn com.my com.sg
		com.ph com.vn com.tw com.hk com.mo com.au com.nz
		cn com.cn
		com.af com.ng com.gh com.ci com.sn com.cm com.cd com.cg com.ga com.mg
		com.ml com.bf com.bj com.ne com.tg com.td com.rw com.bi com.et com.dj
		com.so com.ke com.ug com.tz com.zw com.zm com.bw com.na com.mu
		com.tr com.ua com.ru com.by com.kz com.uz com.ge com.am com.az
		com.gi com.mt com.cy com.lc com.vc com.ag com.ai com.bh com.kh
		cat cv tm to ws fm tv nu st sh ac
	`) {
		domains["google."+suffix] = "service-google"
	}
	return domains
}
