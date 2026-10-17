#!/usr/bin/env bash

parse_byte_size() {
  local raw="${1//[[:space:]]/}" number unit whole fraction scale multiplier
  [[ "$raw" =~ ^([0-9]+([.][0-9]+)?)([[:alpha:]]*)$ ]] || return 1
  number="${BASH_REMATCH[1]}"
  unit="${BASH_REMATCH[3]}"
  unit="${unit^^}"
  case "$unit" in
    "" | B) multiplier=1 ;;
    KB) multiplier=1000 ;;
    MB) multiplier=1000000 ;;
    GB) multiplier=1000000000 ;;
    TB) multiplier=1000000000000 ;;
    KIB) multiplier=1024 ;;
    MIB) multiplier=1048576 ;;
    GIB) multiplier=1073741824 ;;
    TIB) multiplier=1099511627776 ;;
    *) return 1 ;;
  esac

  if [[ "$number" == *.* ]]; then
    whole="${number%%.*}"
    fraction="${number#*.}"
    scale=1
    for ((index = 0; index < ${#fraction}; index++)); do
      scale=$((scale * 10))
    done
    whole=$((10#$whole))
    fraction=$((10#$fraction))
    ((fraction * multiplier % scale == 0)) || return 1
    printf '%s\n' "$((whole * multiplier + fraction * multiplier / scale))"
    return
  fi
  printf '%s\n' "$((10#$number * multiplier))"
}
