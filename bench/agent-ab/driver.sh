#!/bin/bash
# Usage: OUT=dir [MODELS="..."] bench/agent-ab/driver.sh ; grade with OUT=dir python3 bench/agent-ab/grade.py
# Runs Pi and OpenCode on both Qwen4 variants: code task + search task. One run at a time.
B=${OUT:-$PWD/agent-ab-out}; H=$(cd "$(dirname "$0")" && pwd); mkdir -p $B
CODE='The unit tests in tests/ fail (run them with: python3 -m unittest). Fix the bugs in the inv package so the code does what its docstrings say, implement top_n, and make the tests pass. Do not modify the tests.'
SEARCH='Use the web search tool to find the year in which Python 3.0 was first released. Reply with just the year.'
MODELS=${MODELS:-"qwen4-35b-a3b qwen4-35b-a3b-gsq-384k"}
for m in $MODELS; do for c in pi opencode; do for t in code search; do
  id=$c-$m-$t; d=$B/runs/$id; rm -rf $d; mkdir -p $d
  if [ $t = code ]; then $H/mkproj.sh $d/w; p=$CODE; else mkdir -p $d/w; p=$SEARCH; fi
  s=$(date +%s)
  if [ $c = pi ]; then
    (cd $d/w && timeout 1200 pi --approve --no-session --model mars/$m --thinking low --mode json -p "$p" >$d/out.jsonl 2>$d/err.txt </dev/null); rc=$?
  else
    (cd $d/w && timeout 1200 opencode run --auto --standalone --model mars/$m --format json "$p" >$d/out.jsonl 2>$d/err.txt </dev/null); rc=$?
  fi
  echo "{\"id\":\"$id\",\"rc\":$rc,\"wall\":$(( $(date +%s) - s ))}" >> $B/runs.jsonl
  echo "$(date +%T) done $id rc=$rc"
done; done; done
