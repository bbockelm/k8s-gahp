#!/bin/sh
# The user's job. It runs in a glidein's slot, so its machine ad is the
# glidein's: it says which site the glidein came from.
site=$(sed -n 's/^GLIDEIN_Site = "\(.*\)"$/\1/p' "$_CONDOR_MACHINE_AD")
echo "site=$site"
echo "input=$(cat input.txt)"
echo "result from $site" > result.txt
