package subtitles

import (
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/m314dev/subapi"
	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/encoding/unicode"
	"golang.org/x/text/transform"
)

// Request is the body of POST /subtitle.
//
// Onsets and Windows come from the caller running Listen over its own video.
// Sending those few hundred floats instead of the video is what lets this
// service hold the API keys while the caller, who has the file, still decides
// what counts as a match.
//
// The endpoint is a batch verifier: Langs (or the legacy Lang) lists the
// languages to fan out across, and the Max* fields bound how many candidates
// are dispatched. The first candidate that passes the audio gate wins the
// whole batch; everything else is cancelled.
type Request struct {
	TMDBID  int    `json:"tmdb_id,omitempty"`
	IMDBID  string `json:"imdb_id,omitempty"`
	Title   string `json:"title,omitempty"`
	Year    int    `json:"year,omitempty"`
	Season  int    `json:"season,omitempty"`
	Episode int    `json:"episode,omitempty"`
	Lang    string `json:"lang"`

	// Langs is the batch language list. When non-empty it is used instead of
	// Lang. "languages" is accepted as an alias by UnmarshalJSON.
	Langs []string `json:"langs,omitempty"`

	Onsets  []float64    `json:"onsets,omitempty"`
	Windows [][2]float64 `json:"windows,omitempty"`

	// MaxTries is the legacy per-source candidate cap. It still bounds how
	// many candidates one source contributes per language query.
	MaxTries int `json:"max_tries,omitempty"`

	// MaxCandidates caps the total number of candidates dispatched for the
	// batch after cross-language/source dedup. 0 means no global cap.
	MaxCandidates int `json:"max_candidates,omitempty"`

	// MaxPerSource caps candidates taken from one source per language query.
	// 0 falls back to MaxTries; a batch-style request with no cap set takes
	// every candidate the source returns.
	MaxPerSource int `json:"max_per_source,omitempty"`

	// MaxPerLang caps candidates dispatched for any one requested language.
	MaxPerLang int `json:"max_per_lang,omitempty"`

	// Concurrency is the maximum number of candidate downloads/verifications
	// running at once for this request. 0 uses the service default (4).
	Concurrency int `json:"concurrency,omitempty"`

	// Enable the translation fallback. Off by default since it costs a
	// subdl pro credit.
	Translate bool `json:"translate,omitempty"`

	// Tone for that translation. Empty lets subdl pick.
	Tone string `json:"tone,omitempty"`
}

// UnmarshalJSON accepts the primary field names plus a set of descriptive
// aliases used by local acceptance harnesses and callers that prefer the
// batch vocabulary.
func (r *Request) UnmarshalJSON(data []byte) error {
	type plain Request // avoid recursing into this UnmarshalJSON
	var p plain
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	var alias struct {
		Languages                []string `json:"languages"`
		CandidateLimit           int      `json:"candidate_limit"`
		MaxCandidatesTotal       int      `json:"max_candidates_total"`
		PerSourceLimit           int      `json:"per_source_limit"`
		MaxCandidatesPerSource   int      `json:"max_candidates_per_source"`
		MaxCandidatesPerLanguage int      `json:"max_candidates_per_language"`
		CandidatesPerLanguage    int      `json:"candidates_per_language"`
		Workers                  int      `json:"workers"`
		Parallelism              int      `json:"parallelism"`
		MaxConcurrency           int      `json:"max_concurrency"`
	}
	if err := json.Unmarshal(data, &alias); err != nil {
		return err
	}
	*r = Request(p)
	if len(r.Langs) == 0 && len(alias.Languages) > 0 {
		r.Langs = alias.Languages
	}
	if r.MaxCandidates == 0 {
		switch {
		case alias.CandidateLimit > 0:
			r.MaxCandidates = alias.CandidateLimit
		case alias.MaxCandidatesTotal > 0:
			r.MaxCandidates = alias.MaxCandidatesTotal
		}
	}
	if r.MaxPerSource == 0 {
		switch {
		case alias.PerSourceLimit > 0:
			r.MaxPerSource = alias.PerSourceLimit
		case alias.MaxCandidatesPerSource > 0:
			r.MaxPerSource = alias.MaxCandidatesPerSource
		}
	}
	if r.MaxPerLang == 0 {
		switch {
		case alias.MaxCandidatesPerLanguage > 0:
			r.MaxPerLang = alias.MaxCandidatesPerLanguage
		case alias.CandidatesPerLanguage > 0:
			r.MaxPerLang = alias.CandidatesPerLanguage
		}
	}
	if r.Concurrency == 0 {
		switch {
		case alias.Workers > 0:
			r.Concurrency = alias.Workers
		case alias.Parallelism > 0:
			r.Concurrency = alias.Parallelism
		case alias.MaxConcurrency > 0:
			r.Concurrency = alias.MaxConcurrency
		}
	}
	return nil
}

// Response is the body of a successful POST /subtitle.
//
// The winner's fields are promoted to the top level for compatibility with
// the original single-candidate API; Results carries the same winner as a
// one-element batch list and Batch carries the concurrency/dedup/isolation
// diagnostics.
type Response struct {
	SRT      string  `json:"srt"` // already shifted
	Source   string  `json:"source"`
	Release  string  `json:"release"`
	Offset   float64 `json:"offset"`
	Scale    float64 `json:"scale"` // 1 unless the subtitle drifted
	HitRate  float64 `json:"hit_rate"`
	Baseline float64 `json:"baseline"`
	Sigma    float64 `json:"sigma"`
	Verified bool    `json:"verified"` // false when no onsets were sent

	Lang       string `json:"lang"`
	Translated bool   `json:"translated,omitempty"`
	FromLang   string `json:"from_lang,omitempty"`

	// Batch envelope additions.
	OK        bool        `json:"ok,omitempty"`
	Status    string      `json:"status,omitempty"`
	Coalesced bool        `json:"coalesced,omitempty"`
	Results   []Response  `json:"results,omitempty"`
	Batch     *BatchStats `json:"batch,omitempty"`
}

// Handler serves POST /subtitle over the given sources with default batch
// settings (concurrency 4, 2s duplicate coalescing, source skip after 3
// consecutive failures). Services that need lifecycle control or custom
// budgets use NewService instead.
//
// No auth here. Put it behind whatever already authenticates your callers.
func Handler(sources []subapi.Source, logger *log.Logger) http.Handler {
	return NewService(sources, Config{Logger: logger}).Handler()
}

// TranslateRequest is the body of POST /ai/translations.
type TranslateRequest struct {
	NID            string `json:"n_id"`
	TargetLanguage string `json:"target_language"`
	Tone           string `json:"tone,omitempty"`
}

// TranscribeRequest is the body of POST /ai/transcriptions.
type TranscribeRequest struct {
	MediaURL string `json:"media_url"`
	Language string `json:"language,omitempty"`
}

// mountAI proxies subdl's AI endpoints under the same paths, so their docs
// apply here too. Jobs aren't waited on: a request that blocks for a minute
// dies to somebody's proxy timeout. Poll GET /ai/translations/{id} and then
// hit /download.
func mountAI(mux *http.ServeMux, s *subapi.SubDL) {
	mux.HandleFunc("POST /ai/translations", func(w http.ResponseWriter, r *http.Request) {
		var req TranslateRequest
		if !decode(w, r, &req) {
			return
		}
		job, err := s.Translate(r.Context(), req.NID, req.TargetLanguage, req.Tone)
		writeJSON(w, job, err)
	})

	mux.HandleFunc("GET /ai/translations", func(w http.ResponseWriter, r *http.Request) {
		jobs, next, err := s.Translations(r.Context(), r.URL.Query().Get("cursor"))
		writeJSON(w, map[string]any{"jobs": jobs, "next_cursor": next}, err)
	})

	mux.HandleFunc("GET /ai/translations/{id}", func(w http.ResponseWriter, r *http.Request) {
		job, err := s.Translation(r.Context(), r.PathValue("id"))
		writeJSON(w, job, err)
	})

	mux.HandleFunc("GET /ai/translations/{id}/download", func(w http.ResponseWriter, r *http.Request) {
		job, err := s.Translation(r.Context(), r.PathValue("id"))
		if err != nil {
			httpError(w, http.StatusBadGateway, err.Error())
			return
		}
		if !job.DownloadReady {
			httpError(w, http.StatusAccepted, "not ready (status "+job.Status+")")
			return
		}
		data, err := s.DownloadTranslation(r.Context(), job)
		if err != nil {
			httpError(w, http.StatusBadGateway, err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/x-subrip")
		w.Write(data)
	})

	mux.HandleFunc("POST /ai/transcriptions", func(w http.ResponseWriter, r *http.Request) {
		var req TranscribeRequest
		if !decode(w, r, &req) {
			return
		}
		job, err := s.Transcribe(r.Context(), req.MediaURL, req.Language)
		writeJSON(w, job, err)
	})

	mux.HandleFunc("GET /ai/filename-search", func(w http.ResponseWriter, r *http.Request) {
		m, err := s.FilenameSearch(r.Context(), r.URL.Query().Get("filename"))
		if err != nil {
			httpError(w, http.StatusBadGateway, err.Error())
			return
		}
		// pass the raw payload through, the endpoint is beta and may have
		// fields FilenameMatch doesn't know about
		w.Header().Set("Content-Type", "application/json")
		w.Write(m.Raw)
	})
}

func decode(w http.ResponseWriter, r *http.Request, out any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(out); err != nil {
		httpError(w, http.StatusBadRequest, err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, v any, err error) {
	if err != nil {
		httpError(w, http.StatusBadGateway, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func httpError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// legacy code pages for subtitles that aren't UTF-8; JSON would turn their
// bytes into U+FFFD and lose the text for good. Unlisted languages use 1252.
var legacy = map[string]*charmap.Charmap{
	"AR": charmap.Windows1256, "FA": charmap.Windows1256, "UR": charmap.Windows1256,
	"HE": charmap.Windows1255, "TR": charmap.Windows1254, "EL": charmap.Windows1253,
	"RU": charmap.Windows1251, "UK": charmap.Windows1251, "BG": charmap.Windows1251,
	"PL": charmap.Windows1250, "CS": charmap.Windows1250, "HU": charmap.Windows1250, "RO": charmap.Windows1250,
}

// toUTF8 returns b as UTF-8: valid UTF-8 as is, UTF-16 by its byte order
// mark, anything else in the language's legacy code page.
func toUTF8(b []byte, lang string) string {
	if utf8.Valid(b) {
		return string(b)
	}
	cm := legacy[strings.ToUpper(lang)]
	if cm == nil {
		cm = charmap.Windows1252
	}
	out, _, err := transform.Bytes(unicode.BOMOverride(cm.NewDecoder()), b)
	if err != nil {
		return strings.ToValidUTF8(string(b), "?")
	}
	return string(out)
}
