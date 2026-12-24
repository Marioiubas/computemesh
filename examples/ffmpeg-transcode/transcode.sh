#!/bin/sh
# The work of one task: transcode clip number $1 of clips/ to MPEG-4 + AAC,
# 320 pixels wide, as out/<same name>.mp4.
#
# The number is the clip's line in a sorted listing, so clips can have any
# name. LC_ALL=C keeps that order the same on every worker, whatever its
# language settings.
set -eu

clip=$(LC_ALL=C ls clips | sed -n "${1}p")
if [ -z "$clip" ]; then
    echo "there is no clip number $1 in clips/" >&2
    exit 1
fi

mkdir -p out
"${FFMPEG:-ffmpeg}" -hide_banner -loglevel error -nostdin -i "clips/$clip" \
    -vf scale=320:-2 -c:v mpeg4 -q:v 4 -threads "$CMESH_CPUS" \
    -c:a aac -b:a 96k "out/${clip%.*}.mp4"
echo "$clip -> ${clip%.*}.mp4"
