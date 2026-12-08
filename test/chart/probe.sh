#!/bin/sh
# Runs in a glidein pod: says who and where it is, then waits.
echo "uid=$(id -u)"
echo "input=$(cat input.txt)"
[ -r ce_osg01.idtoken ] && echo "token=readable"
sleep "$1"
echo "done"
