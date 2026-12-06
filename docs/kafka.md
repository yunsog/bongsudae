# Bongsudae Kafka messages

This document describes the messages Bongsudae (release 0.2) writes to Kafka.
The format is the OpenBMP Message Bus API **v1.7**, the same as the output of openbmpd 2.2.3,
so consumers written for openbmpd can read Bongsudae output without changes.
Where openbmpd does not follow the RFCs, Bongsudae follows the RFCs; those cases are listed in section 7.

See also: the web API reference (`api.md`) and the user manual (`manual.md`).

---

## 1. Topics

| Topic (default prefix) | Content | Key |
|---|---|---|
| `openbmp.parsed.unicast_prefix` | IPv4 / IPv6 unicast route lines (add / del) | peer hash |
| `openbmp.parsed.peer` | peer up / down | peer hash |
| `openbmp.parsed.router` | router init / term (BMP session start / end) | router hash |
| `openbmp.bmp_raw` | BMP messages exactly as received from the router (not parsed) | router hash |
| `openbmp.parsed.labeled_unicast_prefix` | (0.3.0+) IPv4 / IPv6 labeled unicast (SAFI 4, including 6PE) route lines: the same 32 fields as unicast_prefix, field 28 labels | peer hash |
| `openbmp.parsed.l3vpn` | (0.3.0+) VPNv4 / VPNv6 (SAFI 128) route lines: 34 fields (section 3.2) | peer hash |
| `openbmp.parsed.multicast_prefix` | (0.3.0+) IPv4 / IPv6 multicast (SAFI 2) route lines: the same 32 fields as unicast_prefix | peer hash |
| `openbmp.parsed.evpn` | (0.3.0+) EVPN (AFI 25 / SAFI 70) route lines: OpenBMP evpn, 40 fields (section 3.3) | peer hash |
| `openbmp.parsed.flowspec` | (0.3.0+) FlowSpec rules (IPv4 / IPv6 / VPN, SAFI 133 / 134). **Bongsudae's own format**, 43 fields (section 3.4, not in OpenBMP) | peer hash |
| `openbmp.parsed.ls_node`, `ls_link`, `ls_prefix` | (0.4.0+) BGP-LS (16388/71, 72, 80). OpenBMP schema fields + rd (section 3.6) | peer hash |
| `openbmp.parsed.l2vpn_vpls` | (0.4.0+) VPLS (25/65). **Bongsudae's own format**, 29 fields (section 3.7) | peer hash |
| `openbmp.parsed.mvpn` | (0.4.0+) MCAST-VPN (1, 2/5). **Bongsudae's own format**, 31 fields (section 3.8) | peer hash |
| `openbmp.parsed.sr_policy` | (0.4.0+) SR Policy (1, 2/73). **Bongsudae's own format**, 32 fields (section 3.9) | peer hash |
| `openbmp.parsed.rt_constraint` | (0.4.0+) RT Constraint (1/132). **Bongsudae's own format**, 26 fields (section 3.10) | peer hash |
| `openbmp.parsed.other_family` | (0.4.0+) every other family (MDT, MUP, CAR, unknown ...). NLRI hex + decodable fields, **Bongsudae's own format**, 32 fields (section 3.11) | peer hash |

- **Same key = same partition = order is kept.** The unicast_prefix and peer messages of one peer are read in the order they were sent.
  Order across topics is not guaranteed (for example, a peer down and that peer's unicast_prefix lines).
- **Splitting the unicast_prefix key (0.2.0+, config `kafka.key_buckets` / option `-key-buckets`, default 0 = one key per peer)** :
  with N > 0 every row goes to bucket FNV-1a("prefix/length") % N, rows of one bucket form one message, and the key is `<peer hash>.<bucket>`.
  One prefix of one router + peer always gets the same key, so its order is kept, while a big full-table peer is spread over several partitions.
  One UPDATE then becomes several messages (one per bucket, adds before deletes as before); the rows themselves (all 32 fields, seq included) do not change.
  Order across different prefixes of one peer is no longer guaranteed. Changing it needs a restart; coordinate with consumers, since one prefix can briefly sit in two partitions.
  - **Bongsudae chooses the partition itself** instead of leaving it to Kafka's murmur2(key): for a key `<peer hash>.<bucket>` the partition is (murmur2(peer hash) + bucket) % number of partitions,
    so the buckets of one peer sit on neighbouring partitions, one each. Other keys (peer, router, bmp_raw messages) use Kafka's default murmur2(key), i.e. the same partition as without buckets.
    Measured on a full routing table (78.9 M rows, 8 partitions), the largest / smallest partition share was 1.73 with one key per peer, 1.21 with bucket keys hashed by Kafka, and 1.00 with this method.
- The topic prefix is set with `-prefix` (config key `kafka.prefix`); the default is `openbmp.parsed`.
  For a test instance use e.g. `-prefix openbmp.test` (topics `openbmp.test.unicast_prefix`, ...).
- The bmp_raw topic name is the prefix with a trailing `.parsed` removed, plus `.bmp_raw`
  (`openbmp.parsed` -> `openbmp.bmp_raw`, `openbmp.test` -> `openbmp.test.bmp_raw`).
- **Forwarding rules** (section 1.1) can send unicast_prefix messages of a given router / peer to other topics, or not at all.
  peer, router and bmp_raw messages are always sent, regardless of the rules.
- No compression (so consumers can read without a compression library).
- openbmpd's `collector`, `bmp_stat` and `base_attribute` topics are not produced. `ls_*` are produced from 0.4.0 (section 3.6).
  (0.4.0+) Every address family is sent to Kafka (section 3.5). Routes of unknown shape go to `other_family` as NLRI hex and are also counted per family (`other_families:` in the stat line). Up to 0.3, BGP-LS, MVPN, RT constraint etc. were counted and dropped.
- (0.3.0+) **Address family topics** (`labeled_unicast_prefix`, `l3vpn`, `multicast_prefix`, `evpn`, `flowspec`, 0.4.0+ `ls_*`, `l2vpn_vpls`, `mvpn`, `sr_policy`, `rt_constraint`, `other_family`) are created when the first such route arrives (log `kafka topic ... : first ... route`).
  Forwarding rules apply to unicast_prefix only; family rows always go to their topic. Row seq numbers share the unicast_prefix sequence.
  `labeled_unicast_prefix` has its own topic (openbmpd mixed it into unicast_prefix, where a withdrawal carries no labels and cannot be told apart from a unicast withdrawal); `multicast_prefix` has no OpenBMP counterpart.

### 1.1 Forwarding rules (unicast_prefix only)

Rules choose the topic(s) for unicast_prefix messages. They are looked up most specific first:

```
peer rule (router IP + peer IP)  ->  router rule (router IP)  ->  default
```

- A rule value is a list of topic names. Each name must start with `unicast_prefix`
  (pattern `^unicast_prefix[A-Za-z0-9_.-]{0,64}$`); the actual topic is `<prefix>.<name>`, e.g. `openbmp.parsed.unicast_prefix1`.
  A topic is created the first time it is used.
- An empty list `[]` means "do not send" (the rule exists). Deleting a rule means "no rule" (the next level applies).
  Deleting a router rule keeps that router's peer rules. The default rule cannot be deleted.
- Without a rules file the default is `["unicast_prefix"]`, i.e. every line goes to `<prefix>.unicast_prefix`.
- A changed rule applies to UPDATEs received after the change; the current RIB is not re-sent to a new topic.
- Rules are stored in a JSON file (`paths.rules`) and changed through the web API (`/api/kafka/rules`, see `api.md`)
  or by editing the file and reloading. File shape:

```json
{
  "default": ["unicast_prefix"],
  "routers": {
    "192.0.2.1": { "topics": ["unicast_prefix1"], "peers": { "198.51.100.7": ["unicast_prefix2"] } },
    "192.0.2.2": { "topics": [] }
  }
}
```

---

## 2. Message layout (parsed topics)

```
V: 1.7
C_HASH_ID: 5d0c8e2a4b7f19c3e6a1d4f80b2c9e57
T: unicast_prefix
L: 385
R: 1

<line 1>
<line 2>
...
```

| Header | Meaning |
|---|---|
| V | format version (`1.7`) |
| C_HASH_ID | collector hash: option `-chash` (config key `bmp.chash`, 32 hex digits). Empty (default) = md5 of the host name, as openbmpd does when `admin_id` is not set |
| T | message type: `unicast_prefix` / `peer` / `router` |
| L | number of bytes of the body (after the empty line) |
| R | number of lines in the body |

- The header ends at the first empty line (`\n\n`). Each body line ends with `\n`; fields are separated by tab (`\t`).
- Inside a field, `\r` is removed, a newline becomes the two characters `\n`, and a tab becomes a space (e.g. router description).
- Timestamps are UTC with microseconds (`2026-01-15 05:05:36.749433`).
  unicast_prefix and peer use the time in the BMP per-peer header; if that is 0, the time the message was received.
  router messages use the time the message was received.
- With `-input kafka` (re-processing a bmp_raw topic), C_HASH_ID and the router hash are taken from the bmp_raw record header.

### 2.1 JSON format (option `-format json`, config `kafka.format = json`, default `openbmp`)

For new consumers that do not read the openbmp format. Topic names, Kafka keys and message splitting (one UPDATE = one add message + one del message, `kafka.key_buckets`)
are the same as above; **only the message value differs**: no header (V / C_HASH_ID / T / L / R), one JSON object per line (NDJSON, each line ends with `\n`). The topic tells the type.

```
{"action":"add","seq":2830337,"hash":"01f2...","router_hash":"e306...","router_ip":"192.0.2.162","base_attr_hash":"4f35...","peer_hash":"ec4a...","peer_ip":"198.51.100.20","peer_asn":64500,"timestamp":"2026-11-01 09:42:10.123456","prefix":"203.0.113.0","prefix_len":24,"is_ipv4":true,"origin":"igp","as_path":"64500 64510","as_path_count":2,"origin_as":64510,"nexthop":"198.51.100.20","med":0,"local_pref":100,"aggregator":"","community_list":"64500:1","ext_community_list":"","cluster_list":"","is_atomic_agg":false,"is_nexthop_ipv4":true,"originator_id":"","path_id":0,"labels":"","is_pre_policy":true,"is_adj_rib_in":true,"large_community_list":""}
{"action":"del","seq":2830338,"hash":"54f4...","router_hash":"e306...","router_ip":"192.0.2.162","peer_hash":"ec4a...","peer_ip":"198.51.100.20","peer_asn":64500,"timestamp":"2026-11-01 09:42:10.123456","prefix":"198.51.100.0","prefix_len":24,"is_ipv4":true,"path_id":0,"labels":"","is_pre_policy":true,"is_adj_rib_in":true}
```

- Field names are the names in the tables of sections 3, 4 and 5, in the same order (peer flags in snake_case: `is_l3vpn`, `is_pre_policy`, `is_ipv4`, `is_loc_rib`, `is_loc_rib_filtered`).
- Values are the openbmp text with a type: numeric fields are JSON numbers, 0 / 1 flags are `true` / `false`, `origin_as` is a number
  (or the text `"{a,b}"` when the path ends with an AS_SET of two or more ASes), `as_path` / `cluster_list` have no leading or trailing space. Other fields (communities etc.) are the same text as in the openbmp format.
- unicast_prefix `del` lines have no attribute fields (base_attr_hash, origin ... originator_id, large_community_list).
- router / peer: empty numeric or flag fields are omitted (e.g. `local_asn` of a Peer Up without OPENs, `bmp_reason` of an up). Empty text fields are `""`.
- Quotes, backslashes and control characters are escaped as JSON requires; invalid UTF-8 becomes `\ufffd`. A newline in a router description is the two characters `\n` as in the openbmp format.
- bmp_raw is unchanged (BMP bytes). Changing the format needs a restart; with `-upgrade` the new format starts at that moment, so coordinate with consumers.
- Message splitting is the same, so the ordering guarantee per router + peer + prefix is the same.

---

## 3. unicast_prefix (32 fields)

One BGP UPDATE produces **at most one add message and one del message**. add and del lines are never mixed in one message;
the add message comes first. Within a message, IPv4 lines come before IPv6 lines.

| # | Name | Example | Meaning |
|---|---|---|---|
| 0 | action | `add` | `add` (announce) / `del` (withdraw) |
| 1 | seq | `1052` | line number, increases by 1 per line across the whole collector, starts from 1 after a restart |
| 2 | hash | `8f44...` | md5(prefix + prefix length as 1 byte + peer_hash) |
| 3 | router_hash | `7f64...` | router hash (section 8) |
| 4 | router_ip | `192.0.2.49` | router address (BMP session source) |
| 5 | base_attr_hash | `c882...` | hash of the path attributes (section 8) |
| 6 | peer_hash | `84c3...` | md5(peer_ip + peer_rd + router_hash) |
| 7 | peer_ip | `2001:db8::20:63` | peer address |
| 8 | peer_asn | `64500` | peer AS |
| 9 | timestamp | `2026-01-15 05:05:36.749433` | UTC |
| 10 | prefix | `2001:db8:100::` | prefix address |
| 11 | prefix_len | `48` | prefix length |
| 12 | isIPv4 | `0` | 1 = IPv4, 0 = IPv6 |
| 13 | origin | `igp` | `igp` / `egp` / `incomplete` |
| 14 | as_path | ` 64496 64497 64498 64511` | **leading space**, one space before each AS. AS_SET: ` {64510,64511}` (braces, comma inside). AS_CONFED_SEQUENCE: ` (65001 65002)`. AS_CONFED_SET: ` [65001,65002]` |
| 15 | as_path_count | `4` | path length per RFC 4271 9.1.2.2: an AS_SET counts as 1; confederation segments count as 0 (RFC 5065) |
| 16 | origin_as | `64511` or `{64510,64511}` | last AS of the last AS_SEQUENCE. **If the path ends with an AS_SET of two or more ASes, the AS_SET text** (RFC 6811: the origin cannot be determined), so this field is not always a number. A set of one AS (`{64512}`) gives that AS (`64512`, 0.2.0+) |
| 17 | nexthop | `2001:db8::20:234` | next hop. IPv4 routes use NEXT_HOP if present, otherwise the MP_REACH next hop. For IPv6, the global address (a link-local second address is not shown) |
| 18 | med | `1000` | MULTI_EXIT_DISC (`0` if absent) |
| 19 | local_pref | `70` | LOCAL_PREF (`0` if absent) |
| 20 | aggregator | `64499 192.0.2.9` | `AS address` |
| 21 | community_list | `64500:8300 64500:8400` | `high:low`, space separated |
| 22 | ext_community_list | `rt=64500:10 soo=64500:600` | space separated, format in 3.1 |
| 23 | cluster_list | `192.0.2.63 192.0.2.61 ` | **trailing space** after each address |
| 24 | isAtomicAgg | `0` | always 0 (as openbmpd) |
| 25 | isNexthopIPv4 | `0` | 1 if the next hop is an IPv4 address |
| 26 | originator_id | `192.0.2.28` | ORIGINATOR_ID |
| 27 | path_id | `0` | ADD-PATH path identifier (RFC 7911) when Add-Path was negotiated in the Peer Up OPENs, otherwise 0 |
| 28 | labels | | always empty |
| 29 | isPrePolicy | `1` | 1 unless the per-peer header L flag (post-policy) is set |
| 30 | isAdjRibIn | `1` | 1 unless the per-peer header O flag (Adj-RIB-Out) is set or the peer type is Loc-RIB |
| 31 | large_community_list | `64500:1:2` | `global:local1:local2`, space separated |

- **del lines**: fields 5 and 13 ~ 26 and 31 are empty (a withdrawal carries no attributes). path_id, isPrePolicy and isAdjRibIn are filled.
- **Loc-RIB lines (RFC 9069) are the lines whose peer_ip (field 7) is `0.0.0.0`** (IPv6 routes too). The Loc-RIB per-peer header carries
  peer address 0, and peer_asn is the router's own AS. isPrePolicy / isAdjRibIn are `1` / `0`, the same as Adj-RIB-Out pre-policy lines,
  so those two fields cannot tell them apart: use peer_ip `0.0.0.0`. The peer message has field 28 isLocRIB = 1.
- (0.4.0+) **Per-family Peer Ups of the same Loc-RIB** (RFC 9069 6.1.1: several emulated peers with the same distinguisher / BGP ID, e.g. Junos inet.0 = IPv4, inet6.0 = IPv6):
  one peer `up` message per Peer Up (same peer hash, info_data of that Peer Up), and the routes stay one peer (a later Peer Up does not clear the other family).
  0.3 treated the second Peer Up as a new session and cleared the table. A peer `down` covers the whole Loc-RIB (BMP does not say which family).
- Junos Loc-RIB sends an IPv6 End-of-RIB but **no IPv4 End-of-RIB**, so that peer stays `synced: false` in the API / `-status` (bongsudae does not count an End-of-RIB the router never sent). Kafka rows and routing tables are not affected.
- **No del lines are sent when a peer goes down.** On a peer `down` (or a router `term`, section 5) the consumer must remove all
  routes of that peer itself (same as openbmpd).
- AS4_PATH is merged into AS_PATH when the session uses 2-byte AS numbers (RFC 6793).

Example (one add line; hashes shortened, fields separated by tabs):

```
add	1052	8f44...	7f64...	192.0.2.49	c882...	84c3...	2001:db8::20:63	64500	2026-01-15 05:05:36.749433	2001:db8:100::	48	0	igp	 64496 64497 64498 64511	4	64511	2001:db8::20:234	1000	70		64500:8300 64500:8400		192.0.2.63 192.0.2.61 	0	0	192.0.2.28	0		1	1	
```

### 3.1 ext_community_list format (RFC 4360, 5668, 7153, IANA registry)

Each 8-byte extended community becomes one token; tokens are separated by one space.
The names (`rt=`, `soo=`, ...) are the same as openbmpd's. Non-transitive types (0x40 bit of the type byte) are formatted
the same way as the transitive ones.

| Kind | Text | Example |
|---|---|---|
| route target / route origin | `rt=AS:N`, `soo=AS:N` (IPv4 type: `rt=address:N`) | `rt=64500:10 soo=64500:600` |
| OSPF domain id / router id / route type (RFC 4577, including the old 0x8000 / 0x8001 / 0x8005 types) | `ospf-did=AS:N`, `ospf-rid=address:N`, `ospf-rt=area-N:TYPE:OPTIONS` (TYPE = O, IA, E, N or a number) | `ospf-did=0:66048 ospf-rt=area-0:E:1 ospf-rid=192.0.2.238:0` |
| connected-to / source AS / VRF route import (RFC 6514) | `colc=AS:N`, `sas=AS:N`, `import=address:N` | `sas=64501:0 import=192.0.2.245:0` |
| L2VPN id / Cisco VPN id | `l2vpn-id=G:0xHEX`, `vpn-id=G:0xHEX` | |
| P2MP next hop | `p2mp-nh=G:N` | |
| link bandwidth (2-byte AS type) | `link-bw=AS:bytes-per-second` (value decoded as IEEE 754 float) | `link-bw=64502:250000` (= 2 Mbit/s) |
| origin validation state (RFC 8097) | `ov=valid` / `ov=not-found` / `ov=invalid` | |
| cost community | `cost=POI:ID:VALUE` (POI = abs, igp, ext, bgp_id or a number) | |
| CP-ORF / default gateway | `cp-orf`, `default-gw` | |
| color / encapsulation (RFC 9012) | `color=N`, `encap=TUNNEL-TYPE` (2 bytes) | `color=1000`, `encap=8` |
| EVPN (RFC 7432) | `mac-mob=FLAGS:SEQ`, `esi-label=FLAGS:LABEL`, `es_import=MAC`, `router_mac=MAC` | `router_mac=00:1a:0b:c0:ff:01` |
| flow spec (RFC 8955) | `flow-rate=AS:bytes-per-second` (IEEE float), `flow-act=` + `S` / `T`, `flow-redir=G:N`, `flow-remark=DSCP` | |
| layer 2 info (RFC 4761) | `l2info=ENCAP:FLAGS:mtu:MTU` | |
| anything else (unknown) | `0xTTSS:` + the 6 value bytes in hex (TT = type, SS = sub-type) | `0x0043:006400000001` |

---

### 3.2 Address family topics (0.3.0+): labeled_unicast_prefix, l3vpn, multicast_prefix

Following the OpenBMP schema (https://www.openbmp.org/api/kafka_message_schema.html, v1.7).

- **labeled_unicast_prefix / multicast_prefix**: the same 32 fields as unicast_prefix (section 3), except
  - 28 `labels` (labeled_unicast_prefix): label values (20-bit MPLS labels), top of stack first, comma separated, e.g. `16001,3`. Empty for multicast.
    The compatibility label 0x800000 of a withdrawal (RFC 8277 2.4) is not printed.
  - 17 `nexthop`: the MP_REACH next hop of that family (6PE next hops stay in their IPv4-mapped form, e.g. `::ffff:192.0.2.9`).
- **l3vpn** (34 fields): fields 0 to 30 as unicast_prefix (including 28 labels), then

| # | Name | Example | Meaning |
|---|---|---|---|
| 31 | route_distinguisher | `64496:1` | RD text (RFC 4364 4.2: type 0 = 2-octet AS:number, 1 = IPv4:number, 2 = 4-octet AS:number), the same form as peer_rd in peer messages |
| 32 | rd_type | `0` | RD type (0 / 1 / 2) |
| 33 | large_community_list | | as field 31 of unicast_prefix |

  - 17 `nexthop`: the VPN next hop without its RD (always 0, 8 bytes).
- Row hash (field 2) of family rows follows the OpenBMP schema: md5(prefix + length byte + [RD 8 bytes (l3vpn)] + peer hash + [path ID 4 bytes if not 0] + [`1` if labels]).
  unicast_prefix row hashes are unchanged (prefix + length + peer hash, as openbmpd).
- JSON format (section 2.1): `labels` is text (`"16001,3"`); l3vpn rows carry `"rd": "64496:1"` and `"rd_type": 0` before `large_community_list`.

### 3.3 evpn (0.3.0+, OpenBMP schema, 40 fields)

| # | Name | Meaning |
|---|---|---|
| 0 - 9 | action ... timestamp | as fields 0 - 9 of unicast_prefix (no prefix fields) |
| 10 - 23 | origin ... originator_id | the attributes of unicast_prefix fields 13 - 26 (empty for del) |
| 24 | path_id | Add-Path |
| 25 / 26 | isPrePolicy / isAdjIn | |
| 27 / 28 | rd / rd_type | `64496:100`, `0` |
| 29 / 30 | originating_router_ip_len / ip | route types 3 and 4 only (`32`, `192.0.2.9`) |
| 31 | ethernet_tag_id | 8 hex digits (`00000064`); empty for type 4 |
| 32 | esi | ESI type 0 = 9 value bytes in hex; 1 / 2 = MAC, space, key / priority; 3 = MAC, local discriminator; 4 = router ID, discriminator; 5 = AS, discriminator. Empty for type 3 |
| 33 / 34 | mac_len / mac | route type 2 only (`48`, `00:11:22:33:44:55`) |
| 35 / 36 | ip_len / ip | the IP of type 2; **for type 5 (RFC 9136) the IP prefix length / address** |
| 37 / 38 | mpls_label1 / mpls_label2 | MPLS label value (20 bits); **the 24-bit VNI when the route carries a VXLAN / NVGRE / VXLAN-GPE encapsulation (ext community encap=8 / 9 / 12, RFC 8365)** |
| 39 | large_community_list | |

- The OpenBMP schema has no route type field (1 Ethernet A-D, 2 MAC/IP, 3 Inclusive Multicast, 4 Ethernet Segment, 5 IP Prefix); in TSV it shows from the filled fields. Unknown types (6+) are skipped.
- Row hash: md5(peer hash + MAC + MAC length + IP + IP length + ESI + RD + route type + [path ID] + [1 if labels]) as in the schema.
- JSON: the same names in snake_case plus `route_type` and, for type 5, `gateway_ip`; empty fields are omitted.
- No routing tables for EVPN yet (Kafka rows only).

### 3.4 flowspec (0.3.0+, Bongsudae's own format: not in the OpenBMP schema)

FlowSpec (RFC 8955 IPv4, RFC 8956 IPv6) carries **traffic rules** (which packets, what action), not routes.
The OpenBMP schema has no FlowSpec topic, so Bongsudae defines one, laid out like the other topics: common fields, then the rule, the actions and the path attributes.

- One topic `<prefix>.flowspec` carries IPv4 (1/133), IPv6 (2/133), VPNv4 (1/134) and VPNv6 (2/134) rules (told apart by isIPv4 and rd)
- key = peer hash; the topic is created when the first rule arrives; forwarding rules (for unicast_prefix) do not apply
- add = rule received (the same rule again means its actions / attributes changed), del = rule withdrawn

| # | Name | Example | Meaning |
|---|---|---|---|
| 0 - 9 | action ... timestamp | | as fields 0 - 9 of unicast_prefix (hash 2: below) |
| 10 | isIPv4 | `1` | 1 for IPv4 rules, 0 for IPv6 |
| 11 | rd | `64496:1` | RD of VPN FlowSpec (SAFI 134), otherwise empty |
| 12 | **rule** | `dst 203.0.113.0/24 proto =6 dport =80,=443` | the whole rule (components in type order, name + value): fields 13 - 25 on one line |
| 13 | dst_prefix | `203.0.113.0/24` | component 1, destination prefix (IPv6 with a non-zero offset: `2001:db8::/32@8`) |
| 14 | src_prefix | `198.51.100.0/24` | component 2, source prefix |
| 15 | protocol | `=6` | component 3, IP protocol (IPv6: next header) |
| 16 | port | `=53` | component 4, source or destination port |
| 17 | dst_port | `=80,=443` | component 5 |
| 18 | src_port | `>=1024&<=65535` | component 6 |
| 19 | icmp_type | `=8` | component 7 |
| 20 | icmp_code | `=0` | component 8 |
| 21 | tcp_flags | `syn&!ack` | component 9 (bits: below) |
| 22 | packet_length | `>=1000` | component 10 |
| 23 | dscp | `=46` | component 11 |
| 24 | fragment | `isf` | component 12 (bits: below) |
| 25 | flow_label | `=5` | component 13 (IPv6 only) |
| 26 | traffic_rate | `0` | action: rate limit in bytes/s (value of ext community `flow-rate=`). **0 = drop**. Empty when absent |
| 27 | traffic_action | `T` | action: `S` (sample) / `T` (terminal = later rules are not evaluated) / `ST` (`flow-act=`) |
| 28 | redirect | `64496:100` | action: redirect to the VRF of this route target (`flow-redir=`) |
| 29 | traffic_marking | `46` | action: rewrite DSCP to this value (`flow-remark=`) |
| 30 - 39 | origin, as_path, as_path_count, origin_as, nexthop, med, local_pref, community_list, ext_community_list, large_community_list | | as in unicast_prefix |
| 40 | path_id | `0` | Add-Path |
| 41 / 42 | isPrePolicy / isAdjRibIn | `1` / `1` | |

- del rows: 5 base_attr_hash and 26 - 39 (actions, attributes) are empty. The rule fields (10 - 25) are filled (what was withdrawn)
- Value text (a short form of the RFC 8955 4.2.1 operators)
  - Numeric components (protocol, ports, ICMP, length, DSCP, flow label): operator + value per term. Operators `=` `>` `<` `>=` `<=` `!=`, always true `true`, always false `false`.
    AND between terms is `&`, OR is `,` (AND binds first: `>=1024&<=2048,=80` = 1024 - 2048 or 80)
  - Bitmask components (tcp_flags, fragment): per term `!` (not) + `=` (all bits must match; without it, any bit) + bit names joined by `|`.
    tcp_flags = `fin` `syn` `rst` `psh` `ack` `urg` `ece` `cwr` (other bits as `0x0100`), fragment = `df` (don't fragment) `isf` (is fragment) `ff` (first) `lf` (last).
    Terms are joined with `&` / `,` as for numbers (`syn&!ack` = SYN and not ACK)
  - Component names in the rule field: `dst` `src` `proto` `port` `dport` `sport` `icmp-type` `icmp-code` `tcp-flags` `len` `dscp` `frag` `flow-label` (space separated)
- Row hash (field 2): md5(isIPv4 1 byte + RD 8 bytes + rule NLRI bytes + peer hash + [path ID]) = the same rule gets the same hash
- A rule with an unknown component type (outside RFC 8955 / 8956) is dropped alone (each rule has its own length, so the next one is still read) and counted in the stat line `other_families:` under its family (e.g. `ipv4-flowspec`)
- JSON: the same names in snake_case; empty fields are omitted; traffic_rate / traffic_marking / path_id are numbers, the rest are strings (rule and components as above)
- Routing table: only when `bmp.rib` lists `ipv4-flowspec` etc. Key = (RD, rule bytes). API list `family=ipv4-flowspec` (rule order); prefix lookup matches rules whose dst_prefix overlaps the prefix

### 3.5 Address families added in 0.4.0: common rules

From 0.4.0 **every address family received over BMP is sent to Kafka** (nothing is dropped). These families have no routing table (Kafka rows only; listing one in `bmp.rib` logs one line at start).

| Family (AFI/SAFI) | Topic | Fields | Section |
|---|---|---|---|
| BGP-LS (16388/71), BGP-LS VPN (16388/72), BGP-LS-SPF (16388/80) | `ls_node`, `ls_link`, `ls_prefix` | OpenBMP schema 27 / 46 / 34 fields + rd at the end | 3.6 |
| VPLS (25/65) | `l2vpn_vpls` | Bongsudae's own, 29 fields | 3.7 |
| MCAST-VPN (1, 2/5) | `mvpn` | Bongsudae's own, 31 fields | 3.8 |
| SR Policy (1, 2/73) | `sr_policy` | Bongsudae's own, 32 fields | 3.9 |
| RT Constraint (1/132) | `rt_constraint` | Bongsudae's own, 26 fields | 3.10 |
| Everything else (MDT, Classful Transport, VPN multicast, CAR, MUP, Encap, Tunnel, unknown families) | `other_family` | Bongsudae's own, 32 fields | 3.11 |

- Topic prefix as for other topics (`openbmp.parsed.`), key = peer hash, topic created on the first row, forwarding rules (unicast_prefix only) do not apply
- Layout of Bongsudae's own topics = **10 leading fields + NLRI fields + 13 trailing fields** (as flowspec):
  - leading 0 - 9: action, seq, hash, router_hash, router_ip, base_attr_hash, peer_hash, peer_ip, peer_asn, timestamp (as unicast_prefix 0 - 9)
  - trailing 13: origin, as_path, as_path_count, origin_as, nexthop, med, local_pref, community_list, ext_community_list, large_community_list, path_id, isPrePolicy, isAdjRibIn
- del rows: base_attr_hash and attribute fields are empty; NLRI fields are filled (what was withdrawn)
- Row hash: md5(peer hash + topic name + NLRI bytes + [path ID]). BGP-LS nodes: see 3.6
- JSON: same names (snake_case). Empty NLRI fields are left out, fields marked `#` are numbers, isPrePolicy / isAdjRibIn / is_ipv4 are true / false
- Routes whose shape is unknown (unknown family, unknown MVPN / BGP-LS route type, unknown VPLS length) go to `other_family` as NLRI hex and are counted per family in the stat line `other_families:` (up to 0.3 they were counted and dropped)

### 3.6 ls_node / ls_link / ls_prefix (BGP-LS, OpenBMP schema)

Field order of the OpenBMP schema (https://www.openbmp.org/api/kafka_message_schema.html, BGP-LS fields of version 1.4) + **one rd field at the end** (RD of BGP-LS VPN = 16388/72, otherwise empty).
Attribute fields come from the BGP-LS attribute (path attribute 29, RFC 9552), add rows only.

**ls_node, 28 fields**: 0 action, 1 seq, 2 hash, 3 base_attr_hash, 4 router_hash, 5 router_ip, 6 peer_hash, 7 peer_ip, 8 peer_asn, 9 timestamp,
10 igp_router_id, 11 router_id, 12 routing_id, 13 ls_id, 14 mt_id, 15 ospf_area_id, 16 isis_area_id, 17 protocol, 18 flags,
19 as_path, 20 local_pref, 21 med, 22 nexthop, 23 name, 24 isPrePolicy, 25 isAdjRibIn, 26 sr_capabilities, 27 rd

**ls_link, 47 fields**: 0 - 9 (as above), 10 igp_router_id, 11 router_id, 12 routing_id, 13 ls_id, 14 ospf_area_id, 15 isis_area_id, 16 protocol,
17 as_path, 18 local_pref, 19 med, 20 nexthop, 21 mt_id, 22 local_link_id, 23 remote_link_id, 24 interface_ip, 25 neighbor_ip,
26 igp_metric, 27 admin_group, 28 max_link_bw, 29 max_resv_bw, 30 unreserved_bw, 31 te_default_metric, 32 link_protection, 33 mpls_proto_mask,
34 srlg, 35 link_name, 36 remote_node_hash, 37 local_node_hash, 38 remote_igp_router_id, 39 remote_router_id, 40 local_node_asn, 41 remote_node_asn,
42 peer_node_sid, 43 isPrePolicy, 44 isAdjRibIn, 45 adj_segment_id, 46 rd

**ls_prefix, 35 fields**: 0 - 9 (as above), 10 igp_router_id, 11 router_id, 12 routing_id, 13 ls_id, 14 ospf_area_id, 15 isis_area_id, 16 protocol,
17 as_path, 18 local_pref, 19 med, 20 nexthop, 21 local_node_hash, 22 mt_id, 23 ospf_route_type, 24 igp_flags, 25 route_tag, 26 ext_route_tag,
27 ospf_fwd_addr, 28 igp_metric, 29 prefix, 30 prefix_len, 31 isPrePolicy, 32 isAdjRibIn, 33 prefix_sid, 34 rd

| Field | Value / source |
|---|---|
| protocol | NLRI protocol-ID: `IS-IS_L1` `IS-IS_L2` `OSPFv2` `Direct` `Static` `OSPFv3` `BGP` (EPE) `RSVP-TE` `Segment-Routing` |
| routing_id | NLRI identifier (8 bytes, decimal) |
| igp_router_id | node descriptor 515: OSPF `192.0.2.1`, IS-IS `0000.0000.0001`, pseudonode `0000.0000.0001.01`, OSPF DR `addr:addr` |
| router_id | node descriptor 516 (BGP router ID, EPE) or attribute 1028 / 1029 (local router ID) |
| ls_id / ospf_area_id | node descriptor 513 (8 hex digits) / 514 (address form) |
| local_node_asn / remote_node_asn | node descriptor 512 |
| mt_id | NLRI TLV 263 (hex, comma separated) |
| flags | attribute 1024: `O` overload `T` attached `E` external `B` ABR `R` router `V` v6 |
| name / isis_area_id | attribute 1026 / 1027 (hex) |
| sr_capabilities | attribute 1034: `<flags hex> <range> <first>, ...` (first = label value, index as `idx<N>`) |
| local_link_id / remote_link_id, interface_ip / neighbor_ip | NLRI TLV 258, 259 / 260 (IPv6 261 / 262) |
| igp_metric | link = attribute 1095, prefix = attribute 1155 |
| admin_group, te_default_metric, srlg (hex, comma separated), link_name | attributes 1088, 1092, 1096, 1098 |
| max_link_bw, max_resv_bw, unreserved_bw | attributes 1089, 1090, 1091: **Kbit/s** (OpenBMP unit; unreserved = 8 priorities, comma separated) |
| link_protection / mpls_proto_mask | attribute 1093 (`ExtraTraffic,Unprotected,Shared,Dedicated1:1,Dedicated1+1,Enhanced`) / 1094 (`LDP,RSVP-TE`) |
| adj_segment_id | attribute 1099: `<flags hex> <weight> <SID>`, comma separated (SID = label, `idx<N>` or SRv6 address) |
| peer_node_sid | attribute 1101 (EPE): `[L ]<weight> <SID>` |
| ospf_route_type | NLRI TLV 264: `Intra` `Inter` `Ext-1` `Ext-2` `NSSA-1` `NSSA-2` |
| prefix / prefix_len | NLRI TLV 265 |
| igp_flags, route_tag, ext_route_tag (hex), ospf_fwd_addr | attributes 1152 (`D` `N` `L` `P`), 1153, 1154, 1156 |
| prefix_sid | attribute 1158: `<flags hex> <algorithm> <SID>` |

- **hash**: ls_node = md5(peer hash + (protocol + identifier + RD + local node descriptor bytes)). local_node_hash / remote_node_hash of ls_link
  and local_node_hash of ls_prefix use the same computation = **the same value as the ls_node hash** (to find the node of a link / prefix).
  The hash of ls_link / ls_prefix rows is computed as in 3.5 (inputs differ from OpenBMP's)
- As in OpenBMP there are no origin / community fields. JSON has the same fields only
- Other NLRI types (e.g. SRv6 SID, type 6) go to `other_family` (nlri_type = type number)

### 3.7 l2vpn_vpls (Bongsudae's own, 29 fields)

NLRI fields 10 - 15: 10 rd, 11 ve_id (#), 12 ve_block_offset (#), 13 ve_block_size (#), 14 label_base (#), 15 pe_address. Then 16 - 28 = the 13 trailing fields of 3.5.

- RFC 4761 (17-byte NLRI): rd, ve_id, ve_block_offset, ve_block_size, label_base (20-bit label value); pe_address empty
- RFC 6074 BGP auto-discovery (12 bytes): rd and pe_address only
- Other lengths: other_family (nlri_type `len=<N>`)

### 3.8 mvpn (Bongsudae's own, 31 fields)

NLRI fields 10 - 17: 10 is_ipv4, 11 route_type (#), 12 rd, 13 originating_router_ip, 14 source_as (#), 15 source, 16 group, 17 route_key. Then 18 - 30 = trailing 13 fields.

| route_type (RFC 6514) | Fields filled |
|---|---|
| 1 Intra-AS I-PMSI A-D | rd, originating_router_ip |
| 2 Inter-AS I-PMSI A-D | rd, source_as |
| 3 S-PMSI A-D | rd, source, group, originating_router_ip |
| 4 Leaf A-D | route_key, originating_router_ip |
| 5 Source Active A-D | rd, source, group |
| 6 Shared Tree Join / 7 Source Tree Join | rd, source_as, source (C-RP for 6), group |

- Wildcard source / group (length 0, RFC 6625) = `*`
- route_key (type 4) = the inner route as space separated `name=value` (e.g. `type=3 rd=64496:100 source=198.51.100.1 group=232.1.1.1 originating_router_ip=192.0.2.1`); a key that cannot be decoded is `type=<N> <hex>`
- Types 8 and above: other_family

### 3.9 sr_policy (Bongsudae's own, 32 fields)

NLRI fields 10 - 18: 10 is_ipv4, 11 distinguisher (#), 12 color (#), 13 endpoint, 14 preference (#), 15 binding_sid, 16 policy_name, 17 candidate_path_name, 18 segment_lists. Then 19 - 31 = trailing 13 fields.

- 10 - 13 = NLRI (RFC 9830 2.1). 14 - 18 = tunnel type 15 of the Tunnel Encapsulation attribute (path attribute 23, RFC 9012), add rows only:
  preference = sub-TLV 12, binding_sid = 13 / 20 (label value or SRv6 address), candidate_path_name = 129, policy_name = 130
- segment_lists = one `w=<weight> <segment> <segment> ...` per segment list (sub-TLV 128), joined with `; `. segment = type A label value, type B SRv6 SID, otherwise `type<N>`

### 3.10 rt_constraint (Bongsudae's own, 26 fields)

NLRI fields 10 - 12: 10 prefix_len (#, 0 or 32 - 96), 11 rt_origin_as (#), 12 route_target. Then 13 - 25 = trailing 13 fields.

- route_target = extended community text (as in ext_community_list, e.g. `rt=64496:100`); shorter than 96 bits: `<hex>/<bits>`
- prefix_len 0 = all route targets (default route); rt_origin_as / route_target empty

### 3.11 other_family (Bongsudae's own, 32 fields)

NLRI fields 10 - 18: 10 afi (#), 11 safi (#), 12 family (name, or `afi/safi`), 13 nlri_type, 14 rd, 15 prefix, 16 labels, 17 detail, 18 nlri. Then 19 - 31 = trailing 13 fields.

- nlri = the route's NLRI bytes in hex (always filled). Other fields only for families that can be decoded:

| Family (AFI/SAFI) | family | Fields filled |
|---|---|---|
| 1, 2/7 Encapsulation (RFC 5512) | ipv4-encap / ipv6-encap | prefix (endpoint) |
| 1, 2/64 Tunnel | ipv4-tunnel / ipv6-tunnel | prefix, detail `tunnel_id=<N>` |
| 1/66 MDT (RFC 6037) | ipv4-mdt | rd, prefix (source address /32), detail `group=<address>` |
| 1, 2/76 Classful Transport (RFC 9832) | ipv4/ipv6-classful-transport | labels, rd, prefix |
| 1, 2/129 VPN multicast (RFC 6513) | ipv4/ipv6-vpn-multicast | labels, rd, prefix |
| 1, 2/83 CAR, 84 VPN-CAR | ipv4/ipv6-car, -vpn-car | nlri_type, (type 1) rd, prefix, detail `color=<N>` |
| 1, 2/85 MUP | ipv4/ipv6-mup | nlri_type `<architecture>/<route type>`, rd |
| Route type unknown to another parser | that family (bgp-ls, ipv4-mvpn, ...) | nlri_type |
| Family not in the registry | `afi/safi` | nlri = the whole NLRI of the MP_REACH / UNREACH (routes cannot be split) |

- Unregistered families and unknown route types are also counted in the stat line `other_families:`

## 4. peer (31 fields)

| # | Name | up example | Meaning |
|---|---|---|---|
| 0 | action | `up` | `up` / `down` |
| 1 | seq | `0` | message number, starts from 0 for each BMP session of the router |
| 2 | hash | `437e...` | peer hash (= peer_hash of unicast_prefix, the Kafka key) |
| 3 | router_hash | `51fc...` | |
| 4 | name | (empty) | always empty (section 7) |
| 5 | remote_bgp_id | `203.0.113.34` | peer BGP identifier (from the per-peer header) |
| 6 | router_ip | `192.0.2.100` | |
| 7 | timestamp | `2026-01-15 23:46:22.487471` | UTC |
| 8 | remote_asn | `64501` | |
| 9 | remote_ip | `198.51.100.99` | peer address |
| 10 | peer_rd | `0:0` | route distinguisher (`0:0` for a global instance peer). Type 0 `AS:N`, type 1 `address:N`, type 2 `AS4:N` |
| 11 | remote_port | `179` | up only |
| 12 | local_asn | `64500` | up only (router side AS, from the router's OPEN) |
| 13 | local_ip | `198.51.100.98` | up only |
| 14 | local_port | `30719` | up only |
| 15 | local_bgp_id | `192.0.2.100` | up only (from the router's OPEN) |
| 16 | info_data | `core view` | (0.4.0~) up only: Peer Up information TLV 0 (free text from the router; several are joined with a space). Empty if none |
| 17 | adv_cap | `MPBGP (1) : afi=1 safi=1 : Unicast IPv4, Route Refresh (2), ...` | capabilities in the OPEN sent by the router (up only), `, ` separated |
| 18 | recv_cap | `Graceful Restart (64), MPBGP (1) : ...` | capabilities in the OPEN received from the peer (up only) |
| 19 | remote_holddown | `90` | hold time in the peer's OPEN (up only) |
| 20 | adv_holddown | `180` | hold time in the router's OPEN (up only) |
| 21 | bmp_reason | `4` | down only (RFC 7854 4.9): 1 local NOTIFICATION, 2 local close without NOTIFICATION, 3 remote NOTIFICATION, 4 remote close without NOTIFICATION, 5 peer de-configured |
| 22 | bgp_error_code | `6` | down only. NOTIFICATION error code for bmp_reason 1 / 3; `0` for bmp_reason 2 / 4 |
| 23 | bgp_error_sub_code | `6` | down only. NOTIFICATION sub-code; `0` for bmp_reason 2 / 4 |
| 24 | error_text | `Other configuration change` | down only, see below |
| 25 | isL3VPN | `0` | 1 if the per-peer header peer type is RD instance (1) |
| 26 | isPrePolicy | `1` | 1 unless the L flag is set |
| 27 | isIPv4 | `1` | address family of the peer address |
| 28 | isLocRIB | `0` | 1 if the peer type is Loc-RIB (3) |
| 29 | isLocRIBFiltered | `0` | 1 if Loc-RIB and the F flag (0x80) is set |
| 30 | table_name | `global` | (0.4.0~) Peer Up information TLV 3 (VRF / Table Name; optional per RFC 9069 5.2.1, `global` for the default table). Both up and down (down carries the name of that session). Junos sends no TLV 3 and puts the table name (`inet.0` / `inet6.0`) in TLV 0 = info_data (allowed by RFC 9736). Empty if none |

error_text (down):

- bmp_reason 1 / 3: the NOTIFICATION error name (RFC 4271), e.g. `Hold timer expired`. For code 6 (Cease) the sub-code name
  (RFC 4486), e.g. `Administratively shutdown`, `Peer de-configured`, `Other configuration change`; `Cease` if the sub-code is unknown.
  Unknown codes: `Unknown <code>/<sub>`.
- bmp_reason 2: `Local (<router_ip>) closed peer (<peer_ip>) session: fsm_event=<FSM event>, No BGP notify message.`
- bmp_reason 4: `Remote peer (<peer_ip>) closed local (<router_ip>) session: No BGP notify message.`

These texts follow openbmpd. The bmp_reason 4 text is taken from the openbmpd source and was not seen in openbmpd output.

Notes:

- **Peer Up without OPEN messages.** Some routers (seen with IOS XR 6.2.3) send a Peer Up that ends after the ports and contains
  neither OPEN message (a violation of RFC 7854 4.10). Bongsudae keeps the session and sends a peer `up` with remote_port, local_ip
  and local_port filled, and local_asn, local_bgp_id, adv_cap, recv_cap and both hold times empty (see section 7).
- **When a router goes away (router `term`), no peer down messages are sent** (same as openbmpd).
  A consumer must treat all peers of that router as down.

---

## 5. router (12 fields)

| # | Name | init example | term example |
|---|---|---|---|
| 0 | action | `init` | `term` |
| 1 | seq | `0` | `1` (per BMP session of the router) |
| 2 | name | `rtr1` (sysName from the Initiation message) | `rtr1` (the same sysName) |
| 3 | hash | `51fc...` (router hash, the Kafka key) | same |
| 4 | ip | `192.0.2.100` | same |
| 5 | description | `Cisco IOS XR Software, Version 6.2.3[Default]\nCopyright ...` (sysDescr; newlines as the characters `\n`) | empty |
| 6 | term_code | `0` | see table below |
| 7 | term_reason | empty | see table below |
| 8 | init_data | Initiation String TLV (type 0) | empty |
| 9 | term_data | empty | Termination String TLV (type 0) |
| 10 | timestamp | `2026-01-15 23:46:29.595604` | time received |
| 11 | bgp_id | empty | empty |

If an Initiation / Termination message carries several TLVs of the same type, their values are joined with a space.

| term_code | term_reason | When |
|---|---|---|
| 0 ~ 4 | RFC 7854 4.5 names: `Session administratively closed`, `Unspecified reason`, `Out of resources`, `Redundant connection`, `Session permanently administratively closed` | the router sent a Termination message |
| 65534 | `Closed by collector: api reset` (+ ` actor=<X-Actor header>` if given) | the connection was closed by the web API reset |
| 65534 | `Closed by collector: not in bmp.allow (config reload)` | after a configuration reload, the router is no longer in the allowed address list |
| 65534 | `Closed by collector: shutdown` | (0.2.0+) Bongsudae is stopping (stop / restart); one per connected router. 0.1 sent no term on shutdown |
| 65535 | `Connection closed` | the TCP connection closed without a Termination message |

- (0.2.0+) When a router opens a new connection (Initiation) while an old one is still open, the old one is closed without a term: consumers see two `init` messages, the new session takes over.

---

## 6. bmp_raw

```
key   = router hash
value = V: 1.7\n
        C_HASH_ID: <collector hash>\n
        R_HASH: <router hash>\n
        R_IP: 192.0.2.38\n
        L: <number of BMP bytes>\n
        \n
        <one BMP message, bytes exactly as received>
```

- One record = one complete BMP message (never a fragment), in the order the router sent them
  (the key is the router hash, so one router stays in one partition).
- Uses: feeding the same stream to another BMP collector; testing a new Bongsudae build in parallel
  (`bongsudae -input kafka -src openbmp.bmp_raw -prefix openbmp.test`).
- Messages that fail to parse are sent too. Forwarding rules do not apply (all routers).
- Produced only with TCP input, when enabled (option `-raw`, config key `bmp.raw`, default on; can be switched by a configuration reload).
- Maximum BMP message size is 1 MB (plus the header); larger messages are treated as broken.

---

## 7. Differences from openbmpd

Bongsudae keeps openbmpd's message format (topics, headers, field order), but where openbmpd does not follow the standards,
Bongsudae follows the RFCs. Consumers that compare text with openbmpd output will see the differences below.

### 7.1 Extended communities (RFC 4360, 7153, IANA registry)

| Case | openbmpd | Bongsudae |
|---|---|---|
| unknown types | dropped (empty token, e.g. `'a  b'`) | kept as `0xTTSS:<value hex>`, e.g. `0x0043:006400000001` |
| non-transitive types (0x40 bit) | all dropped (the bit is not cleared because of C integer promotion) | formatted like the transitive type |
| old OSPF types 0x8000 / 0x8001 / 0x8005 (RFC 4577) | dropped (e.g. `'ospf-did=0:66048  '`) | `ospf-rt=`, `ospf-rid=`, `ospf-did=` |
| link bandwidth | IEEE float bits printed as an integer (`link-bw=64502:1215570944`) | decoded float, bytes per second (`link-bw=64502:250000`) |
| flow spec traffic-rate | integer converted to float | decoded IEEE float |
| IPv4-specific type: colc / sas / link-bw numbers | byte order reversed (little-endian) | network byte order |
| 4-byte AS type `import=` | split as if the global part were a 2-byte AS | `AS4:N` |
| L2VPN id (sub-type 0x0a) | printed as `vpn-id=` (same as the Cisco VPN id) | `l2vpn-id=` |
| EVPN MAC mobility / ESI label | contains a space (looks like two tokens); flags printed as a raw byte character | one token, flags as a number |
| encapsulation (RFC 9012) | only 1 byte of the tunnel type | 2-byte tunnel type |

### 7.2 AS_SET (RFC 4271, RFC 6811)

| Field | openbmpd | Bongsudae |
|---|---|---|
| as_path | ` { 64510 64511 }` | ` {64510,64511}` (one token when split on spaces) |
| as_path_count | each AS inside the set is counted | one AS_SET counts as 1 (RFC 4271 9.1.2.2); confederation segments count as 0 (RFC 5065) |
| origin_as when the path ends with an AS_SET | the last AS in the set (`{64510,64511}` -> `64511`) | the set text (`{64510,64511}`), because the origin cannot be determined (RFC 6811). A set of one AS (`{64512}`) gives `64512` (0.2.0+; 0.1 gave `{64512}`) |

### 7.3 Other differences

| Item | openbmpd | Bongsudae |
|---|---|---|
| peer name (peer field 4) | reverse DNS name of the peer address | always empty (no rDNS lookups) |
| router name in `term` | reverse DNS name of the router address | the sysName from the router's Initiation message (no rDNS lookups) |
| Peer Up without OPEN messages (RFC 7854 violation by the router) | fails to parse it, closes the whole router connection and emits router `term` 65534; no routes from that router are processed | keeps the connection, emits a peer `up` with empty capability / AS / hold time fields (section 4), logs one line and counts it in the statistics (`peer_up_no_open`) |
| router_hash | computed by a method that could not be reproduced from its inputs | md5(router IP + C_HASH_ID). Because peer_hash, hash, base_attr_hash and the Kafka keys are derived from it, these values differ from openbmpd's for the same router |
| bmp_raw | messages that fail to parse are not sent | every received message is sent |
| (0.2.0+) NLRI trailing bits after the prefix length (RFC 4271 4.3) | not checked | cleared, e.g. `10.1.1` with length 23 becomes `10.1.0.0/23` |
| (0.2.0+) AGGREGATOR / AS4_AGGREGATOR from a 2-octet AS peer (RFC 6793 4.2.3) | | AGGREGATOR AS 23456 : aggregator = AS4_AGGREGATOR; any other AS : AS4_AGGREGATOR and AS4_PATH are ignored |

With these rules applied to openbmpd output, Bongsudae's output was compared line by line with openbmpd's on the same input;
no other differences were found in unicast_prefix lines. peer messages are identical except for seq.

---

## 8. Hashes

All hashes are lower-case hex MD5 of the concatenated inputs (strings as text, no separators).

| Hash | Input |
|---|---|
| router_hash | router IP + C_HASH_ID (with `-input kafka`: the R_HASH of the bmp_raw record) |
| peer_hash | peer IP + peer RD text (e.g. `0:0`) + router_hash |
| hash (route line) | prefix address text + prefix length as 1 byte + peer_hash |
| base_attr_hash | as_path + nexthop + aggregator + origin + med + local_pref + community_list + ext_community_list + peer_hash, where med and local_pref are 4-byte little-endian integers (not text) |
| C_HASH_ID | option `-chash`; if empty, md5(host name) |

peer_hash, hash and base_attr_hash use the same method as openbmpd (checked against openbmpd output); only router_hash differs.

## 9. TCP stream (0.5.0+, config `[stream]`)

A TCP output for consumers that do not use Kafka. Each line is a line from this document with the topic name and a tab in front.
Kafka output and existing Kafka consumers are unchanged (turning the stream on does not change a single Kafka byte).

- Address `stream.listen`, allowed clients `stream.allow` (others are closed at once), up to 4 consumers at a time (more get a `stream\terror\t…` line and are closed)
- Line kinds: `unicast_prefix` (32 fields), `peer` (31), `router` (12) only. No address-family topics (l3vpn ...) and no bmp_raw
- Only with `-format openbmp` (not started with json). Rows the forwarding rules do not send are not in the stream either

### 9.1 Connection

```
consumer -> (optional, within 3 s) views=in-pre,loc-rib   views whose route lines to receive (none or views=all = all)
collector -> stream	hello	0.5.0	views=all
             openbmp.parsed.router	init	0	…           per router: router init (routers with a live BMP session)
             openbmp.parsed.peer	up	0	…               per peer of that router: peer up (peers that are up)
             openbmp.parsed.unicast_prefix	add	0	…     that peer's routes (add lines made from the route table)
             …
             stream	snapshot_end	<snapshot lines>     end of the snapshot (router, peer and route lines counted)
             openbmp.parsed.unicast_prefix	del	123	…    then live lines (the same lines as Kafka, same seq)
             stream	keepalive	2026-11-23 12:00:00      every 30 s (UTC). No line for 60 s = treat the stream as dead
```

- View names: `in-pre`, `in-post`, `out-pre`, `out-post`, `loc-rib` (as in the API `view=`). The choice applies to **both the snapshot and live** route lines (router / peer lines are always sent)
- A first line other than `views=` gets `stream\terror\t…` and the connection is closed. Anything else the consumer sends is read and discarded

### 9.2 Snapshot lines (made from the route table)

| Field | Difference from live lines |
|---|---|
| seq | `0` |
| timestamp | time of the last add of that route (seconds, microseconds 0) |
| peer up local_asn (12), local_bgp_id (15) | empty (not kept in the peer state). Other peer fields are from that Peer Up |
| router init init_data (8) | empty |

Other route line fields (hashes, AS_PATH, communities ...) are the same as the Kafka line made from the same UPDATE.
Families not in `bmp.rib` have no route lines (router / peer lines only).

### 9.3 Nothing lost, nothing doubled

The snapshot copies one peer at a time under the router lock, and that peer's live lines are sent only for changes after the copy.
So snapshot + live = every route table change once, in order (no offsets to manage as with Kafka).
Live lines of peers already copied are mixed into the snapshot: apply every line as it comes, also before `snapshot_end`.

### 9.4 origin_as on del lines (stream only)

Field 16 `origin_as` of a `unicast_prefix` del line holds **the origin of the withdrawn route** (the route of that router / peer / view / path id before the delete; `{a,b}` for an AS_SET).
Empty if the route was not in the route table. Kafka del lines stay empty.
A consumer can count peers per (prefix, origin) without keeping every route.

### 9.5 Slow consumers, disconnects

- Live lines go through a per-consumer buffer of `stream.buffer` MB (default 256). A consumer that falls that far behind is **disconnected** (router reading and Kafka never wait). Log `stream <addr> : closed (slow)`, metric `bongsudae_stream_closed_total{reason="slow"}`
- The snapshot is made only as fast as the consumer reads (collector memory = one peer's copied routes). A single write blocked for 60 s closes the connection
- On reconnect everything starts again from the snapshot
- `-upgrade` (state format 3, 0.5.0+): **consumers in the live phase keep their connection**; nothing changes on the consumer side. While routers are paused, queued lines are written out and the socket is passed to the new process, which goes on with the next live line (no hello, no snapshot, nothing lost or doubled; no lines for the few seconds of the pause).
  The new process reads its route tables (seconds) before reading routers again, so del lines keep their origin_as (the pause is that much longer, only when consumers were passed)
- Not passed (they reconnect and get a snapshot): consumers still in the snapshot, consumers whose queue is not written within 5 s, an old or new binary that does not know state format 3, consumers now outside the new `stream.allow`
- Size: about 68 million routes = about 24 GB of snapshot; at 50,000 lines/s a consumer needs about 23 minutes (the collector makes a line in about 5 µs). Live is about 3,000 lines/s, over 50,000 lines/s while routers resend their tables

---

## 10. Elasticsearch output (0.5.0+, config `[elastic]`)

bongsudae can write to Elasticsearch directly, without Kafka in between. Each row sent to Kafka (sections 3 to 5, 3-2, 3-4) becomes one document, sent with `_bulk`.
The document layout is the one an earlier Kafka-to-Elasticsearch consumer used, so existing indexes and dashboards keep working.

- Works next to Kafka, or alone (empty `kafka.brokers`, no bmp_raw then)
- `-format openbmp` only (with json the collector does not start)

### 10-1. Indexes

| Row (topic) | Index | action |
|---|---|---|
| unicast_prefix | `<index>-<date>` (default `bmp-2026-11-28`) | `add`, `del` |
| peer | same | `peer_up`, `peer_down` |
| router | same | `router_init`, `router_term` |
| l3vpn (VPNv4 / VPNv6) | `<index>vpn-<date>` | `add`, `del` |
| flowspec | `<index>flowspec-<date>` | `add`, `del` |

- Date = the date of the document `timestamp` (UTC). Other family topics (labeled, multicast, evpn ...) are not sent
- unicast_prefix: only rows that the forwarding rules send to the default topic `unicast_prefix`

### 10-2. Document fields

`timestamp` = `@timestamp` = the BMP time of the row as `2026-11-28T01:02:03.456+00:00` (milliseconds, truncated).
If it cannot be read, is more than 6 hours old or more than 5 minutes ahead, the **time of sending** is used and `badtime` is counted (common for peer up rows: the time the session came up).
If a number field (peer_asn, as_path_count, med ...) is not a number, the row is dropped.
`router`, `peer_ip`, `next_hop`, `originator_id` = the address replaced by its name from the names file (10-3), or the address itself.

**unicast_prefix** (parentheses = field number in the row, section 3)

| Fields | add | del |
|---|---|---|
| action (0), router (4), peer_ip (7), peer_asn (8, number), timestamp / @timestamp (9), prefix (10 `/` 11), is_ipv4 (12 = `1`) | yes | yes |
| origin (13), as_path (14, leading space kept), as_path_count (15, number, empty = 0), origin_as (16, text), next_hop (17), med (18, number), community_list (21), ext_community_list (22) | yes | |
| is_pre_policy (29 = `1`), is_adj_in (30 = `1`) | yes | yes |
| large_community_list (31, empty if missing) | yes | |
| local_pref (19, number), cluster_list (23), originator_id (26): **only when the peer AS is in `local_as`** (iBGP, Loc-RIB: attributes that only mean something inside the AS) | yes | |

**peer** (section 4): action `peer_up` / `peer_down`, router (6), peer_ip (9), peer_asn (8), timestamp (7), is_pre_policy (26).
For down, reason = `<24> (bmp <21>, bgp <22>/<23>)` (e.g. `admin shutdown (bmp 1, bgp 6/2)`)

**router** (section 5): action `router_init` / `router_term`, router (4), timestamp (10). For term, reason = `<7> (term <6>)`

**l3vpn** (section 3-2): action, router, peer_ip, peer_asn, timestamp, family (`vpnv4` / `vpnv6`), rd (31), rd_type (32), prefix, is_ipv4, path_id (27), is_pre_policy, is_adj_in, labels (28, when present).
add also: origin, as_path (spaces trimmed), as_path_count, origin_as, next_hop, med, local_pref, community_list, ext_community_list, cluster_list, originator_id (26, empty if none), large_community_list (33).
Number fields that are not numbers become 0 (the row is kept, unlike unicast)

**flowspec** (section 3-4): action, router, peer_ip, peer_asn, timestamp, family (`ipv4-flowspec`, `ipv6-flowspec`, with an rd `vpnv4-flowspec` / `vpnv6-flowspec`), is_ipv4 (10), rule (12), path_id (40), is_pre_policy (41), is_adj_in (42), rd (11, when present),
components dst_prefix ... flow_label (13 to 25, empty ones left out), traffic_rate (26, float, `0.0` = drop), traffic_action (27), redirect (28), traffic_marking (29, number) (when present).
add also: origin (30), as_path (31), as_path_count, origin_as, next_hop (34), med, local_pref, community_list, ext_community_list, large_community_list (39)

### 10-3. Filters, sampling, names (changed by reload)

- **iBGP filter** (unicast_prefix / peer only): with no settings, every row is stored, iBGP or eBGP
  - iBGP = rows whose peer AS is one of `local_as`. **Loc-RIB rows (peer address 0.0.0.0 / ::) are not iBGP** and are always stored, as are eBGP rows
  - `ibgp = all` (default) stored, `none` not stored, `routers` stored only when the router is in `ibgp_routers`
  - In addition, iBGP rows are not stored when both the router and the peer are in `ibgp_skip_between` (e.g. between route reflectors)
- **Sampling** (unicast_prefix only): prefixes found in the `prefix` field of `sample_index` documents (read every 10 minutes, up to 1000) are sent only `sample_keep` of the time (default 0.01 = 1 %). For prefixes with far too many updates. If reading fails, the previous list is kept
- **Names file** (`names`): one `IP<TAB>name` per line (# lines and empty lines skipped). Addresses are compared in canonical form (`2001:DB8:0::1` = `2001:db8::1`); if an address appears twice the later line wins. Re-read on reload and when the file changes (modification time checked every minute); a file with a bad line is not used (the previous list is kept and the error logged)

### 10-4. Sending, and when Elasticsearch is slow

- Router goroutines only put messages in a queue (`buffer` MB). **When the queue is full, new messages are dropped and their rows counted** (`es_drop`): router reading and Kafka never wait for Elasticsearch
- Each of `workers` workers takes messages from the queue, builds documents, and sends one `_bulk` per 5000 documents or 5 seconds (request timeout 30 s)
- Retried: HTTP 429 / 5xx / connection errors (the same batch, waiting 1 s, doubling up to 30 s). If only some documents get 429, only those are sent again
- Not retried: other 4xx for the whole request, and per-document errors such as mapping errors: counted as `es_fail`, one log line
- On exit (SIGTERM) and on `-upgrade` (before exec, with routers paused): the queue is sent for up to 10 s; what is left is logged as `elastic flush timeout : ...`
- Speed: one worker builds about 110,000 unicast documents per second
- Status: `es_docs= es_drop= es_fail=` in the minute stat line (that minute), `elastic` in `/api/stats` (totals), `bongsudae_es_*` in `/metrics`
