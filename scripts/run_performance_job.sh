#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 10 ]]; then
    echo "Usage: $0 CMSSW_BASE CFG INPUT_LIST TUPLE_OUTPUT NANO_OUTPUT GLOBAL_TAG MAX_EVENTS THREADS REPORT_EVERY OUTPUT_DESTINATION" >&2
    exit 2
fi

cmssw_base=$1
cfg=$2
input_list=$3
tuple_output=$4
nano_output=$5
global_tag=$6
max_events=$7
threads=$8
report_every=$9
output_destination=${10}

if [[ ! -d "$cmssw_base/src" ]]; then
    echo "CMSSW project area does not exist: $cmssw_base" >&2
    exit 2
fi
if [[ ! -r /cvmfs/cms.cern.ch/cmsset_default.sh ]]; then
    echo "CMS environment is unavailable: /cvmfs/cms.cern.ch/cmsset_default.sh" >&2
    exit 2
fi

job_dir=${_CONDOR_SCRATCH_DIR:-$PWD}
cd "$job_dir"
if [[ ! -f "$cfg" ]]; then
    echo "Configuration file does not exist in the job directory: $cfg" >&2
    exit 2
fi
if [[ ! -f "$input_list" ]]; then
    echo "Input list does not exist in the job directory: $input_list" >&2
    exit 2
fi
input_files=$(paste -sd, "$input_list")
if [[ -z "$input_files" ]]; then
    echo "Input list is empty: $input_list" >&2
    exit 2
fi

source /cvmfs/cms.cern.ch/cmsset_default.sh
pushd "$cmssw_base/src" >/dev/null
eval "$(scram runtime -sh)"
popd >/dev/null

cmsRun "$cfg" \
    "inputFiles=$input_files" \
    "tupleOutputFile=$tuple_output" \
    "nanoOutputFile=$nano_output" \
    "globalTag=$global_tag" \
    "maxEvents=$max_events" \
    "threads=$threads" \
    "reportEvery=$report_every"

for output in "$tuple_output" "$nano_output"; do
    if [[ ! -s "$output" ]]; then
        echo "Expected output is missing or empty: $output" >&2
        exit 1
    fi
done

if [[ "$output_destination" != root://* ]]; then
    echo "Output destination must be a root:// URI: $output_destination" >&2
    exit 2
fi
if ! command -v xrdcp >/dev/null 2>&1; then
    echo "xrdcp is unavailable in the job environment" >&2
    exit 2
fi

for output in "$nano_output" "$tuple_output"; do
    destination="${output_destination%/}/$output"
    echo "Uploading $output to $destination"
    xrdcp \
        --force \
        --posc \
        --cksum adler32 \
        --rm-bad-cksum \
        --retry 3 \
        --nopbar \
        "$output" \
        "$destination"
done

echo "Completed and uploaded: $tuple_output $nano_output"
