// SPDX-License-Identifier: Apache-2.0

// Elasticsearch 출력의 두 목록 (0.5.0~, docs/elastic.md 3 장)
//
//   - 이름 파일 (설정 elastic.names) : "IP<TAB>이름" 줄. 문서의 router / peer_ip / next_hop / originator_id 를 이름으로.
//     없는 주소는 IP 그대로. 같은 주소가 여러 번이면 뒤의 줄. reload 때와 파일이 바뀌었을 때 (1 분마다 봄) 다시 읽음
//   - 샘플 목록 (설정 elastic.sample_index) : ES 의 그 index 에 있는 문서의 "prefix" 칸 (최대 1000 개).
//     그 프리픽스의 unicast_prefix 줄은 sample_keep 비율만 남김 (업데이트가 너무 많은 프리픽스). 10 분마다 다시 읽음
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"time"
)

// esNames : IP -> 이름 (바뀌면 통째로 새로 만들어 atomic 으로 바꿈 = 읽는 쪽은 잠금 없음)
type esNames struct {
	m     map[string]string
	path  string
	mtime time.Time
}

// lookup : 그대로 찾고, 없으면 정규형 (netip) 으로 한 번 더, 그래도 없으면 IP 그대로
func (n *esNames) lookup(ip string) string {
	if v, ok := n.m[ip]; ok {
		return v
	}
	if a, err := netip.ParseAddr(strings.TrimSpace(ip)); err == nil {
		if v, ok := n.m[a.String()]; ok {
			return v
		}
	}
	return ip
}

// readNames : 이름 파일을 읽음. 빈 줄 / # 줄은 건너뜀, 주소가 틀린 줄은 오류 (어느 줄인지)
func readNames(path string) (*esNames, error) {
	fh, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer fh.Close()
	st, err := fh.Stat()
	if err != nil {
		return nil, err
	}
	n := &esNames{m: map[string]string{}, path: path, mtime: st.ModTime()}
	sc := bufio.NewScanner(fh)
	for no := 1; sc.Scan(); no++ {
		line := strings.TrimRight(sc.Text(), "\r")
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		ip, name, ok := strings.Cut(line, "\t")
		a, err := netip.ParseAddr(strings.TrimSpace(ip))
		if !ok || err != nil {
			return nil, fmt.Errorf("%s:%d : want \"IP<TAB>name\"", path, no)
		}
		n.m[a.String()] = strings.TrimSpace(name)
	}
	return n, sc.Err()
}

// setNames : 이름 파일을 (다시) 읽어 바꿈. 빈 path = 이름 없음. 읽지 못하면 앞의 것을 그대로 두고 오류
func (e *esOut) setNames(path string) error {
	if path == "" {
		e.names.Store(&esNames{})
		return nil
	}
	n, err := readNames(path)
	if err != nil {
		return err
	}
	e.names.Store(n)
	log.Printf("elastic names %s : %d addresses", path, len(n.m))
	return nil
}

// reloadNames : reload (SIGHUP) 때 지금 이름 파일을 다시 읽음. 틀리면 앞의 목록 그대로 + 기록
func (e *esOut) reloadNames() {
	if e == nil {
		return
	}
	if p := e.names.Load().path; p != "" {
		if err := e.setNames(p); err != nil {
			log.Printf("elastic names : %v (keeping the old list)", err)
		}
	}
}

// namesLoop : 1 분마다 이름 파일의 수정 시각을 보고 바뀌었으면 다시 읽음
func (e *esOut) namesLoop(ctx context.Context) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		n := e.names.Load()
		if n.path == "" {
			continue
		}
		st, err := os.Stat(n.path)
		if err != nil || st.ModTime().Equal(n.mtime) {
			continue
		}
		if err := e.setNames(n.path); err != nil {
			esErrs.add(fmt.Sprintf("elastic names : %v (keeping the old list)", err))
		}
	}
}

// sampleLoop : 샘플 목록을 바로 한 번, 그 뒤 10 분마다 읽음. 실패하면 앞의 목록 그대로
func (e *esOut) sampleLoop(ctx context.Context, index string) {
	for {
		if m, err := e.readSample(ctx, index); err != nil {
			esErrs.add(fmt.Sprintf("elastic sample %s : %v (keeping the old list)", index, err))
		} else {
			e.sample.Store(&m)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(esSampleEach):
		}
	}
}

// readSample : GET <index>/_search 로 "prefix" 칸 최대 1000 개
func (e *esOut) readSample(ctx context.Context, index string) (map[string]bool, error) {
	q := []byte(`{"query":{"match_all":{}},"size":1000,"_source":["prefix"]}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.base+"/"+index+"/_search", bytes.NewReader(q))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.auth != "" {
		req.Header.Set("Authorization", e.auth)
	}
	resp, err := e.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d %s", resp.StatusCode, firstLine(raw))
	}
	var r struct {
		Hits struct {
			Hits []struct {
				Source struct {
					Prefix string `json:"prefix"`
				} `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, err
	}
	m := map[string]bool{}
	for _, h := range r.Hits.Hits {
		if h.Source.Prefix != "" {
			m[h.Source.Prefix] = true
		}
	}
	return m, nil
}
