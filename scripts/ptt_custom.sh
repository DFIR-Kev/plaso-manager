#!/bin/bash
# ptt.sh ("Process That Thing!") -- Hal Pomeranz (hrpomeranz@gmail.com)
# Version: 3.0.0 - 2025-09-08
#
# Usage: ptt.sh [options] mountpoint outputdir
#
# Created to post-process mounted Linux images and UAC collections.
# Currently performs the following tasks:
#
#    -- Builds file system (mactime) timeline
#    -- Builds log2timeline timeline with JSON output
#    -- Runs bulk_extractor against each mounted partition
#    -- Uses strings from bulk_extractor to extract audit.logs,
#          both classic and new-style Syslog logs, and Apache style web logs
#          (will include carved logs and gzip-ed logs thanks to bulk_extractor)
#    -- Creates bodyfile output from wtmp records carved by bulk_extractor
#    -- Makes a list of archive files found in the image
#    -- Makes a list of hidden directories (name starts with ".") in the image
#    -- Optionally will grep for supplied IOCs with "-i iocfile"
#          (fixed string search, NOT regex)
#

usage() {
    cat <<EOM
Post-processing for mounted images

Usage: $0 [-H hostname] [-W workdir] [-i iocs] [-L] mountpoint outputdir

    -i iocs      Path to file containing IOC strings (optional)
    -H hostname  Hostname used in output files (default: mounted /etc/hostname)
    -L           Do not run log2timline
    -W workdir   Local dir in case output dir is non-Linux file system
EOM
    exit 1;