# LACeS Anycast Census

[![DOI](https://img.shields.io/badge/DOI-10.1145%2F3730567.3764484-blue)](https://doi.org/10.1145/3730567.3764484)
[![License: CC BY-NC-SA 4.0](https://img.shields.io/badge/License-CC%20BY--NC--SA%204.0-lightgrey.svg)](https://creativecommons.org/licenses/by-nc-sa/4.0/)
[![Website](https://img.shields.io/badge/Website-manycast.net-blue)](https://manycast.net)

[LACeS: an Open, Fast, Responsible and Efficient Longitudinal Anycast Census System](https://doi.org/10.1145/3730567.3764484)

**Contact:** [remi.hendriks@utwente.nl](mailto:remi.hendriks@utwente.nl)

## Contents

- [Downloading census data](#downloading-census-data)
- [LACeS Explorer — interactive web interface](#laces-explorer--interactive-web-interface)
- [Using the Python helper](#using-the-python-helper)
- [Understanding the dataset](#understanding-the-dataset)
  - [Data recommendations](#data-recommendations)
  - [Detection methods](#detection-methods)
- [Data structure](#data-structure)
- [Measurement methodology](#measurement-methodology)
- [Running your own census](#running-your-own-census)
- [License](#license)
- [Citation](#citation)

## Downloading census data

### Available formats

The parquet files in this repository can be downloaded in alternative formats via the [manycast.net REST API](https://manycast.net/api/docs):

| Format | Example |
|--------|---------|
| `.parquet` | `https://manycast.net/api/v1/export/IPv4-latest.parquet` |
| `.parquet.gz` | `https://manycast.net/api/v1/export/IPv4-latest.parquet.gz` |
| `.csv` | `https://manycast.net/api/v1/export/IPv4-latest.csv` |
| `.csv.gz` | `https://manycast.net/api/v1/export/IPv4-latest.csv.gz` |
| `.json` | `https://manycast.net/api/v1/export/IPv4-latest.json` |
| `.json.gz` | `https://manycast.net/api/v1/export/IPv4-latest.json.gz` |

Replace `latest` with a specific date (e.g., `2026-03-22`) to download a historical snapshot. Both IPv4 and IPv6 are available with prefixes `IPv4-` and `IPv6-`.

**Example:**
```bash
curl -O https://manycast.net/api/v1/export/IPv4-2026-03-22.csv
```

See the [full API documentation](https://manycast.net/api/docs) for querying individual prefixes, ASNs, and daily statistics.

## LACeS Explorer — interactive web interface

We provide an [interactive dashboard](https://manycast.net) for querying, visualizing, and exploring the census data:

**Search & lookup.** Enter any IP address, prefix, ASN, domain, or TLD to look up anycast status, geolocation of detected PoPs, and related network information.
Historical snapshots are available for all census dates since March 21, 2024.

**Compare mode.** Select two different census dates to track how anycast deployment changed over time.

**RIPE Atlas integration.** Run the geolocation algorithm on public RIPE Atlas results.

**Analytics.** Statistics over time, anycast by region, Hilbert curve of anycast space, ...

## Using the Python helper

The [`census_helper.py`](census_helper.py) file provides convenience functions for downloading and filtering the dataset. Requires `pandas`, `pyarrow`, and `requests`.

### Basic usage

```python
import census_helper

# Download latest snapshot and filter to high-confidence anycast prefixes
census = census_helper.download_latest("v4")
anycast = census_helper.filter_anycast(census, "v4")

# Or use comprehensive coverage (includes borderline cases)
anycast = census_helper.filter_anycast(census, "v4", confidence="comprehensive")
```

### Command-line usage

```bash
python census_helper.py --ip-version v4 --date latest --prefixes-only
python census_helper.py --ip-version v4 --date 2026-03-22 --confidence comprehensive
```

## Understanding the dataset

### Data recommendations

Depending on requirements we recommend the following filtering:

**High confidence:**
```
(AB > 3) || (GCD > 1) || (CHAOS > 1)
```

**Comprehensive coverage:**
```
(AB > 1) || (GCD > 1) || (CHAOS > 1)
```

### Detection methods

The census uses three detection methods:

**Anycast-based (AB):** Detects anycast using anycast.
A prefix is considered anycast if multiple PoPs receive replies.
See [MAnycast2](https://www.sysnet.ucsd.edu/sysnet/miscpapers/manycast2-imc20.pdf) for details.
Three probe protocols are used: ICMP/ping, TCP SYN/ACK, and DNS/UDP.

- **False positives (FPs):** This method is known to produce FPs, especially when the number of receiving PoPs is < 4.

**Latency-based (GCD):** Detects anycast using latency measurements and Great-Circle-Distance calculations.

- **False negatives (FNs):** Highly accurate, but struggles with detecting regional anycast (i.e., anycast deployed within a tight geographic area).

**Label-based (CHAOS):** Detects anycast by parsing CHAOS (`hostname.bind`, `id.server`) and NSID labels for DNS servers to extract geohints.
Extracted locations are verified using RTT plausibility checks (see [MiGreedy](https://github.com/rhendriks/MiGreedy)).

-**Incomplete:** Works only for anycast DNS targets that configure such labels with encoded geolocations.

**NOTE**
We provide unicast geolocation results when AB > 1 but GCD == 1.
This may help with determining whether AB results are FPs or GCD results are FNs.

## Data structure

### File paths

**Latest files (updated daily):**
```
IPv4-latest.parquet
IPv6-latest.parquet
routed-prefixes-IPv4-latest.csv
routed-prefixes-IPv6-latest.csv
stats-latest
```

**Historical files (since March 21, 2024):**
```
YYYY/MM/DD/IPv4.parquet
YYYY/MM/DD/IPv6.parquet
YYYY/MM/DD/IPv4.csv
YYYY/MM/DD/IPv6.csv
YYYY/MM/DD/stats
```

### Columns

| Column | Description |
|--------|-------------|
| `prefix` | The candidate anycast prefix: /24 for IPv4 (e.g., `1.0.0.0/24`), /48 for IPv6 |
| `AB` | Locations found using anycast-based method |
| `GCD` | Locations found using latency-based method |
| `CHAOS` | Locations found using label-based method |
| `partial` | Whether partial anycast was detected (IPv4 only) |
| `backing_prefix` | Corresponding IP routing table prefix (RouteViews) |
| `ASN` | ASN(s) announcing the prefix (MOASes separated by `_`) |
| `locations` | One entry per geolocated location (see below) |

For `AB` and `GCD` we scan with multiple protocols, these values reflect the highest value found.
We probe `AB` using ICMP, UDP, TCP.
We probe `GCD` using ICMP, TCP.
We probe `CHAOS` using DNS.

Per-protocol breakdown is available on manycast.net

### Locations column

| Field | Description |
|-------|-------------|
| `id` | [GeoNames](https://www.geonames.org/) ID of the city, or `NoCity` when no candidate city lies within the RTT disc |
| `city` | City the site is placed in, using iGreedy's algorithm (the most populous candidate) |
| `country_code` | 2-character country code (ISO 3166-1 alpha-2) |
| `lat` | City latitude |
| `lon` | City longitude |
| `candidate_diameter` | Maximum pairwise distance (km) between surviving candidate cities; smaller values indicate higher precision |
| `num_constraints` | Number of overlapping discs that refined the candidate set; higher values indicate higher confidence in the result |

**Note:** Geolocation is at airport granularity for dates before 2026-10-03 ( `id` contains an IATA 3-letter airport code before)

### CSV format

We publish routed-prefixes-IPv*.csv that contains:
```
prefix,asn
4.144.0.0/12,8075
```
This file contains all IP routing table prefixes in which we detect anycast with high confidence (i.e., `backing_prefix` column in the .parquet).
We provide this file as this allows easy analysis using routed prefixes and is easily accessible via GitHub's web UI.
Furthermore, it simplifies joint analysis using bgp.tools' list (that classifies anycast based on the routed prefix) for those using our dataset in combination with theirs.

We note that a `backing_prefix` may contain a mix of unicast and anycast addresses (see paper for details).
Assuming the entire `backing_prefix` is anycast leads to many FPs, especially for the larger prefixes (up to /8 for IPv4).
Our recommendation is to assess anycast addresses using the /24, /48 blocks in the .parquet file.

## Measurement methodology

### Targets

Each probe protocol (ICMP, TCP, DNS) has its own hitlist per IP version, with several ranked targets per /24 (IPv4) or /48 (IPv6).
We probe the ranked targets of a prefix iteratively,
stopping once one responds,
to reduce probing costs (see [MAnycastR's ranked hitlists](https://github.com/rhendriks/MAnycastR#uscisi-ant-hitlists)).
The order of sources below are the order of probing preference.

| Source | Description | ICMPv4 | TCPv4 | DNSv4 | ICMPv6 | TCPv6 | DNSv6 |
|--------|-------------|:------:|:-----:|:-----:|:------:|:-----:|:-----:|
| LACeS feedback loop | Anycast targets from earlier censuses, plus Ark full GCD scan targets | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| LACeS responders | Addresses that replied to the same protocol in the last 7 daily censuses | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [USC/ISI ANT hitlist](https://ant.isi.edu/datasets/index.html) | Ranked ping-responsive addresses per /24 | ✓ | | | | | |
| [OpenINTEL](https://www.openintel.nl/) A/AAAA | Addresses seen in A/AAAA records | ✓ | ✓ | | ✓ | ✓ | |
| [OpenINTEL](https://www.openintel.nl/) infra:ns | Authoritative name server addresses | | | ✓ | | | ✓ |
| [DNS Dependency Graph](https://storage.dacs.utwente.nl/sommeser-dnsdep/index.html) | Authoritative name server addresses (UT DACS, IIJ Labs) | | | ✓ | | | ✓ |
| [anycast-prefixes](https://github.com/bgptools/anycast-prefixes) | bgp.tools' list of anycast prefixes | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [Public DNS servers](https://public-dns.info/) | Public DNS name servers | | | ✓ | | | ✓ |
| [ODNS](https://odns-data.netd.cs.tu-dresden.de/) | Open DNS resolvers and forwarders (TU Dresden) | | | ✓ | | | |
| [IPv6 Hitlist](https://ipv6hitlist.github.io/) | Responsive addresses: ICMP, UDP/53, TCP/80 and TCP/443 (TUM) | | | | ✓ | ✓ | ✓ |
| [IPv6-SRA](https://ipv6-sra.realmv6.org/) | Ping-responsive router addresses (TU Dresden, HAW Hamburg) | | | | ✓ | ✓ | |

Hitlists are rebuilt every Sunday.
We are happy to share our weekly hitlists on request ([remi.hendriks@utwente.nl](mailto:remi.hendriks@utwente.nl)),
provided you have permission from the data sources that require it.

### Aliased prefixes

Starting from 2026-10-17, we scan aliased prefixes (using TUM's aliased prefixes list) at /40-prefix granularity.
This is necessary as the large number of /48-prefixes within these aliased ranges are infeasible to scan daily (using reasonable probing rates).
We note that some aliased prefixes are observed to have a mix of anycast and unicast ranges within.
Therefore, our coverage at /40-prefix granularity is too coarse in some cases.

### Partial anycast

To minimize daily probing impact, we scan at /24 granularity.
However, some prefixes contain mixed unicast and anycast IP addresses (see paper for details) which we detect using multi-target probing.

## Running your own census

We make all measurement and analysis tooling publicly available under the MPL 2.0 license:

### Measurement tooling

[MAnycastR](https://github.com/rhendriks/MAnycastR) provides implementations for AB and GCD measurements

### Geolocation

[MiGreedy](https://github.com/rhendriks/MiGreedy) is our optimized implementation of [iGreedy's algorithm](https://ieeexplore.ieee.org/document/7470242) for IP geolocation, designed for large-scale production censuses.
It supports unicast geolocation, improved detection using intersection, and confidence/accuracy metrics.
MiGreedy also extracts locations from geohints in labels (CHAOS).

## License

The census data in this repository is licensed under
[CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/).

Some fields are derived from third-party data with their own terms;
see [ATTRIBUTION.md](ATTRIBUTION.md).

## Citation

When using this dataset for academic research, please cite the following paper:

```bibtex
@inproceedings{10.1145/3730567.3764484,
  author = {Hendriks, Remi and Luckie, Matthew and Jonker, Mattijs and Sommese, Raffaele and van Rijswijk-Deij, Roland},
  title = {LACeS: an Open, Fast, Responsible and Efficient Longitudinal Anycast Census System},
  year = {2025},
  booktitle = {Proceedings of the 2025 Internet Measurement Conference}
}
```
