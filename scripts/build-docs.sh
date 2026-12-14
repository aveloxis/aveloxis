#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
# SPDX-License-Identifier: MIT
#
# build-docs.sh — rebuild the tracked docs/_build/html, or change nothing.
#
# README's "Build docs" recipe (0.29.305). The recipe before it deleted the
# tracked search index and then built in place, so a build that stopped (a
# missing Sphinx, a toolchain at other versions, a warning under -W) left a
# tracked tree without its index or half rewritten by another Sphinx. This
# script does three things, in order, and stops at the first that fails:
#
#   1. Finds sphinx-build: $AVELOXIS_DOCS_VENV/bin (default
#      ~/.cache/aveloxis/docsvenv/bin), else PATH. Its version and every
#      package docs/requirements.txt pins must be installed at the pinned
#      version, in the Python that runs it; otherwise it refuses, naming what
#      is missing or different.
#   2. Builds into a new directory beside the tracked one, from nothing:
#      -E (every page), its own doctree cache (-d), so no stale search index
#      or cached environment can survive into the result, and -W
#      --keep-going (the warnings-as-errors gate of CI and Read the Docs).
#   3. Only after a clean build, swaps the result in for docs/_build/html by
#      two renames on one file system: the tracked tree is never half
#      written, and is missing only between the two renames. If the second
#      fails, or the script is stopped between them, the previous tree is
#      put back; if it cannot be, the script says where it is.
#
# One run at a time (0.29.306): a run holds docs/_build/.build-docs.lock (a
# directory: mkdir is atomic) from before its build to its end, and a second
# run refuses while it is there. Two runs at once could otherwise nest one
# site inside the other: between one run's two renames there is no html, and
# the other run moved its own in, so the first one's second rename moved its
# tree INTO it. As a second guard, the second rename is refused when
# something is already at docs/_build/html. The lock holds a file, owner,
# naming the run's process and when it started (0.29.307), so that a refused
# run can say whose lock it is and how to tell a stale one (left by a run
# killed with SIGKILL, or by a host that crashed) from a live one.
#
# The cleanup always finishes (0.29.307): INT, TERM and HUP do not end it
# (its trap for them does nothing; the programs it runs can still be
# stopped, 0.29.308), it runs without set -e, says what it could not remove,
# and removes the lock last, and only its own (0.29.308).
#
# The tracked layout is docs/_build/html and nothing else: Sphinx's doctree
# cache (.doctrees/, Python pickles) and Python's __pycache__ are not
# tracked (.gitignore says why), so the cache is built outside the tree and
# no bytecode is written or read from the checkout (PYTHONDONTWRITEBYTECODE,
# and an empty PYTHONPYCACHEPREFIX for the build: docs/_ext is imported from
# its source). Anything in docs/_build/html that the build does not produce
# is dropped with the old tree; the tracked tree is exactly Sphinx's output.
#
# AVELOXIS_DOCS_DIR (default: this checkout's docs/) names the source tree;
# the output is its _build/html. The tests point it at a scratch tree.
set -euo pipefail

# The pin check and the build see one Python environment (0.29.306): what
# would put other packages ahead of the toolchain's own for one of them and
# not the other (PYTHONPATH, PYTHONHOME, the user site) is removed for both,
# and the check runs with -P (the current directory is not put on its path,
# as it is not on the build's). Before, the check ran isolated (-I) and the
# build did not, so a PYTHONPATH holding another version of a pinned package
# passed the check and rewrote the site. Nothing this script runs writes
# Python bytecode: not into the toolchain's virtualenv, not into the checkout.
unset PYTHONPATH PYTHONHOME PYTHONUSERBASE
export PYTHONNOUSERSITE=1
export PYTHONDONTWRITEBYTECODE=1

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
docs=${AVELOXIS_DOCS_DIR:-$root/docs}
venv=${AVELOXIS_DOCS_VENV:-$HOME/.cache/aveloxis/docsvenv}
req=$docs/requirements.txt
parent=$docs/_build
out=$parent/html
lock=$parent/.build-docs.lock

# What cleanup needs to know. build: the directory beside the tracked tree
# (empty until it is made); installed: the new tree was moved into place.
build=""
have_lock=0
lock_refused=0
made_parent=0
installed=0
refused=0
stopped=0

say() {
	printf 'build-docs: %s\n' "$@" >&2
}

# read_owner reads the lock's owner file (0.29.308): owner_state is none
# (there is none), unreadable (it is there and cannot be read) or read, and
# then owner_pid and owner_started are what it records ("" for what it does
# not).
read_owner() {
	owner_state=none owner_pid="" owner_started=""
	if [ -e "$lock/owner" ] || [ -L "$lock/owner" ]; then
		owner_state=unreadable
		if [ -f "$lock/owner" ] && [ -r "$lock/owner" ]; then
			owner_state=read
			local key value
			while read -r key value || [ -n "$key" ]; do
				case $key in
				pid) owner_pid=$value ;;
				started) owner_started=$value ;;
				esac
			done <"$lock/owner" 2>/dev/null || owner_state=unreadable
		fi
	fi
}

# refuse says why and exits; cleanup then says what was left where.
refuse() {
	say "$@"
	refused=1
	exit 1
}

cleanup() {
	# A second signal, or a removal that fails, must not end the cleanup
	# before the lock is removed and the messages are said (0.29.307): its
	# trap for the signals does nothing, and it runs without set -e; each
	# step that can fail says so itself. Not ignored (0.29.308): a program
	# started under an ignored signal keeps ignoring it, so a Ctrl-C could
	# not stop an rm that hung. A trapped one is reset for the programs the
	# cleanup runs: a Ctrl-C stops the rm, the cleanup says what it could
	# not remove, and goes on to the lock.
	trap ':' INT TERM HUP
	set +e
	# Stopped or refused between the two renames: the previous tree is in
	# $build/previous and the new one is not in its place. Put the previous
	# one back, unless that cannot be done: then $build is kept, and the
	# script says where the previous tree is.
	local left="" kept=0
	if [ -n "$build" ] && [ "$installed" -eq 0 ] && [ -d "$build/previous" ] && [ ! -e "$build/html" ] && [ -d "$out" ]; then
		# Stopped as the second rename finished: the new tree is in place.
		installed=1
	fi
	if [ -n "$build" ] && [ "$installed" -eq 0 ] && [ -d "$build/previous" ]; then
		if [ -e "$out" ] || [ -L "$out" ]; then
			left="something else is at $out now"
		elif ! mv "$build/previous" "$out"; then
			left="it could not be moved back, and there is no $out"
		fi
	fi
	if [ -n "$left" ]; then
		say "the previous site was not put back ($left): it is at $build/previous" \
			"to put it back, move away whatever is at $out, then run: mv \"$build/previous\" \"$out\""
	elif [ -n "$build" ] && ! rm -rf "$build"; then
		kept=1
		say "could not remove this run's build directory $build (rm says why, above); remove it by hand: chmod -R u+w \"$build\" && rm -rf \"$build\""
	fi
	if [ -z "$left" ]; then
		if [ "$installed" -eq 1 ]; then
			if [ "$stopped" -eq 1 ]; then
				say "stopped after the new site was moved into place; $out is the new build"
			fi
		elif [ "$kept" -eq 1 ]; then
			if [ "$refused" -eq 1 ]; then
				say "refused; $out is as it was, and this run's build directory is left (above)"
			elif [ "$stopped" -eq 1 ]; then
				say "stopped; $out is as it was, and this run's build directory is left (above)"
			fi
		elif [ "$lock_refused" -eq 1 ]; then
			# Not "$out is as it was": a run the lock was left by may have
			# moved it aside (the refusal says where, if so).
			say "refused; nothing was changed by this run"
		elif [ "$refused" -eq 1 ]; then
			say "refused; nothing was changed ($out is as it was)"
		elif [ "$stopped" -eq 1 ]; then
			say "stopped; nothing was changed ($out is as it was)"
		fi
	fi
	# The lock last: no other run starts before this one has said all. Only
	# this run's (0.29.308): one whose owner file names this run, or one
	# whose owner file is missing or records no pid (this run was stopped
	# before it wrote it, or could not write it whole). One whose owner file
	# names another process, or cannot be read, was replaced by hand: it is
	# left as it is.
	if [ "$have_lock" -eq 1 ]; then
		read_owner
		if [ "$owner_state" = none ] || { [ "$owner_state" = read ] && { [ "$owner_pid" = "$$" ] || [ -z "$owner_pid" ]; }; }; then
			if ! rm -rf "$lock"; then
				say "could not remove this run's lock $lock (rm says why, above); no run can start while it is there: remove it by hand: rm -rf \"$lock\""
			fi
		elif [ "$owner_state" = read ]; then
			say "left the lock $lock as it is: it was replaced by hand while this run went on (its owner file names pid $owner_pid, not this run's $$)"
		else
			say "left the lock $lock as it is: it was replaced by hand while this run went on (its owner file cannot be read)"
		fi
	fi
	# Only when it is empty: whatever else is there (a build directory that
	# could not be removed, said above) keeps it, as it should.
	if [ "$made_parent" -eq 1 ]; then
		rmdir "$parent" 2>/dev/null
	fi
}
# Taken before anything is made, so whatever is made is cleaned up.
trap cleanup EXIT
trap 'stopped=1; exit 130' INT TERM HUP

[ -f "$req" ] || refuse "there is no $req to check the toolchain against"

install_hint="install the pinned toolchain: python3 -m venv \"$venv\" && \"$venv/bin/pip\" install -r \"$req\" (Python 3.12 or later)"

# 1a. sphinx-build.
if [ -x "$venv/bin/sphinx-build" ]; then
	sphinx=$venv/bin/sphinx-build
elif sphinx=$(command -v sphinx-build); then
	:
else
	refuse "sphinx-build is not installed: it is not in $venv/bin, and not on PATH" "$install_hint"
fi

# 1b. The Python that runs sphinx-build (0.29.306), found as the kernel and
# env find it (0.29.307), read from its first line before anything is run
# through that line (0.29.308). The first line of the script is read from
# the file a link to it resolves to (a Homebrew sphinx-build is a link into
# its own virtualenv from a bin/ that holds another python3), and:
#
#   - #!/path/to/python... names its Python directly;
#   - #!/usr/bin/env python... names the Python env finds: the program word
#     looked up where env looks for it. One word after env is read alike
#     everywhere. More than one is not: macOS's kernel hands env each word
#     as its own argument, Linux's hands it all of them as ONE argument,
#     which GNU env reads as one option or one program name. Only -S, as
#     the first word, has both envs read the words alike (BSD env splits
#     the word after it, GNU env the rest of the argument, and both read
#     options from the words that come out), so a line with more than one
#     word after env is followed only in the form
#     #!/usr/bin/env -S [options] [NAME=value ...] python... (0.29.308);
#     any other is refused as not portable. In it this script models only
#     what it can follow: words free of quotes, $, \, control characters
#     and a leading # (which -S reads by rules of its own, and GNU's -S
#     splits at a carriage return where BSD's does not), -u NAME, -i or -,
#     -v, --, and NAME=value settings. -P is refused on its own (GNU env
#     has none: such a line runs on macOS only). env looks in a PATH=
#     setting's directories when there is one, else in this script's PATH;
#     with the environment cleared (-i, -) or PATH removed (-u PATH) and no
#     PATH= setting, it looks in a default path of its own, which this
#     script cannot know portably, so that is refused. The settings, -u and
#     -i are passed to the check, which runs through that env too, with the
#     Python env found named by its path. Any other option or form (-C, -0,
#     -a, a second -S, an attached -uNAME, a long option) is refused,
#     naming the first line and AVELOXIS_DOCS_VENV: the check could
#     otherwise run in another Python, or another directory, than the
#     build;
#   - a first line that names no Python (#!/bin/sh, a relocatable
#     virtualenv's launcher, which runs the python3 beside the resolved
#     script; #!/usr/bin/env bash, a pyenv shim) leaves the python3 (or
#     python) beside the resolved script (1d). Without one the script
#     refuses: the check is never run under a program that is not a Python.
#
# The first line's own arguments to the Python (-E, -s, -I) are passed to
# the check, ahead of its -P -B, so that the check's path is built by the
# build's rules (-E, for one, puts the user site back, PYTHONNOUSERSITE
# notwithstanding). -I with -P is no conflict: -I implies -P. For a
# #!/path/to/python line the words are split as macOS's kernel splits them;
# Linux's passes two or more as one argument ("-E -s"), which the Python
# refuses ("Unknown option"), so there such a toolchain is refused at its
# --version (1c), before any check runs.
resolved=$sphinx
for ((hops = 0; hops < 40; hops++)); do
	[ -L "$resolved" ] || break
	link=$(readlink -- "$resolved")
	case $link in
	/*) resolved=$link ;;
	*) resolved=${resolved%/*}/$link ;;
	esac
done
[ -L "$resolved" ] && refuse "$sphinx: too many levels of symbolic links"
shebang=""
IFS= read -r shebang <"$resolved" || true
words=()
case $shebang in
"#!"*) read -r -a words <<<"${shebang#\#!}" || true ;;
esac
interp=${words[0]-}
py=""        # the Python that runs sphinx-build
pyargs=()    # the first line's arguments to it
checker=()   # what the check runs under: env, with the first line's settings
names=""     # what the first line names instead of a Python
venv_hint="point AVELOXIS_DOCS_VENV at the virtualenv of the pinned toolchain, whose bin/ holds sphinx-build and the python3 that runs it"
case ${interp##*/} in
python*)
	# A relative path is the kernel's too: from the current directory.
	py=$interp
	pyargs=(${words[@]+"${words[@]:1}"})
	;;
env)
	checker=("$interp")
	program=""
	setpath="" have_setpath=0  # a PATH= setting's
	cleared=0                  # -i, -, or -u PATH: env's own PATH is gone
	options=1                  # env still reads options here
	unmodeled=""
	penv=""                    # env's -P, which GNU env does not have
	for ((i = 1; i < ${#words[@]}; i++)); do
		word=${words[i]}
		if [ "$options" -eq 1 ]; then
			case $word in
			-S)
				# The first word only (a second is not modeled), and every
				# word after it, the program's arguments too.
				if [ "$i" -ne 1 ]; then
					unmodeled="a second -S"
					break
				fi
				for ((j = i + 1; j < ${#words[@]}; j++)); do
					case ${words[j]} in
					*[\'\"\\\$]* | \#* | *[[:cntrl:]]*)
						unmodeled="-S with ${words[j]}"
						break 2
						;;
					esac
				done
				continue
				;;
			-P*)
				penv=$word
				break
				;;
			-v) continue ;;
			-u)
				if ((i + 1 >= ${#words[@]})); then
					unmodeled=$word
					break
				fi
				((i += 1))
				checker+=(-u "${words[i]}")
				if [ "${words[i]}" = PATH ]; then
					cleared=1
				fi
				continue
				;;
			-i | -)
				checker+=(-i)
				cleared=1
				continue
				;;
			--)
				options=0
				continue
				;;
			-*)
				unmodeled=$word
				break
				;;
			esac
			options=0
		fi
		case $word in
		PATH=*)
			setpath=${word#PATH=}
			have_setpath=1
			checker+=("$word")
			;;
		*=*) checker+=("$word") ;;
		*)
			program=$word
			pyargs=(${words[@]+"${words[@]:i+1}"})
			break
			;;
		esac
	done
	# In this order: -P whatever else the line holds, then the form, then
	# what the -S form holds.
	[ -z "$penv" ] || refuse "$sphinx runs its Python through env with -P ($penv; its first line: $shebang): GNU env, Linux's, has no -P, so such a line runs on macOS only, and this script does not follow it" \
		"$venv_hint" "$install_hint"
	if ((${#words[@]} > 2)) && [ "${words[1]}" != -S ]; then
		refuse "$sphinx runs its Python through env with more than one word after env and no -S first (its first line: $shebang): such a line is not portable, since Linux passes everything after env to it as one argument, which env then reads as one option or one program name; use -S, as in #!/usr/bin/env -S python3 -E" \
			"$venv_hint" "$install_hint"
	fi
	[ -z "$unmodeled" ] || refuse "$sphinx runs its Python through env with an option this script does not follow ($unmodeled; its first line: $shebang), so the pin check could run in another Python than the build" \
		"$venv_hint" "$install_hint"
	case ${program##*/} in
	python*)
		if [ "$have_setpath" -eq 1 ]; then
			search=$setpath
		elif [ "$cleared" -eq 1 ]; then
			refuse "$sphinx runs $program through env with no PATH to look in (its first line: $shebang): env then looks in a default path of its own, which this script cannot know" \
				"$venv_hint" "$install_hint"
		else
			search=$PATH
		fi
		py=$(
			PATH=$search
			command -v "$program"
		) || refuse "$sphinx runs $program through env (its first line: $shebang), and there is no $program on the PATH env would search ($search)" "$install_hint"
		;;
	*)
		names="it runs ${program:-nothing} through env"
		checker=()
		pyargs=()
		;;
	esac
	;;
*) names="it runs ${interp:-nothing}" ;;
esac

# 1c. Its version, against the sphinx pin.
want=""
shopt -s nocasematch
while IFS= read -r line || [ -n "$line" ]; do
	if [[ $line =~ ^[[:space:]]*sphinx[[:space:]]*==[[:space:]]*([^[:space:]#]+) ]]; then
		want=${BASH_REMATCH[1]}
	fi
done <"$req"
shopt -u nocasematch
[ -n "$want" ] || refuse "$req pins no sphinx version (sphinx==X)"
if ! have=$("$sphinx" --version 2>&1); then
	refuse "$sphinx --version failed: $have" "$install_hint"
fi
have=${have##* }
if [ "$have" != "$want" ]; then
	refuse "$sphinx is Sphinx $have; $req pins sphinx==$want" "$install_hint"
fi

# 1d. Every pinned package, through that Python; for a first line that
# names none, the python3 (or python) beside the resolved script.
if [ -z "$py" ]; then
	for candidate in "${resolved%/*}/python3" "${resolved%/*}/python"; do
		if [ -x "$candidate" ]; then
			py=$candidate
			break
		fi
	done
	[ -n "$py" ] || refuse "cannot find the Python that runs $sphinx: its first line (${shebang:-none}) names no Python that runs it ($names), and there is no python3 or python beside $resolved" \
		"$venv_hint" "$install_hint"
fi
[ -x "$py" ] || refuse "cannot run the Python that runs $sphinx: $py (its first line: ${shebang:-none})" "$install_hint"

# The check needs -P (the current directory kept off the path), which
# Python 3.11 added; an older one is refused by its version, not by its
# "Unknown option: -P". Only standard output is read, and in it only the
# line that says the version (0.29.308): what a Python writes as it starts
# (a PYTHONWARNINGS it cannot parse, -X importtime, -v) goes to standard
# error, which is left to the terminal.
pyout=$(${checker[@]+"${checker[@]}"} "$py" ${pyargs[@]+"${pyargs[@]}"} -B -c 'import sys; print("pyversion=%d.%d" % sys.version_info[:2])') ||
	refuse "could not run $py to learn its version (what it said, if anything, is above)${pyout:+; it printed: $pyout}" "$install_hint"
pyversion="" major="" minor=""
while IFS= read -r line; do
	if [[ $line =~ ^pyversion=([0-9]+)\.([0-9]+)$ ]]; then
		major=${BASH_REMATCH[1]}
		minor=${BASH_REMATCH[2]}
		pyversion=$major.$minor
	fi
done <<<"$pyout"
[ -n "$pyversion" ] ||
	refuse "could not tell which Python $py is: it printed ${pyout:-nothing}" "$install_hint"
if [ "$major" -lt 3 ] || { [ "$major" -eq 3 ] && [ "$minor" -lt 11 ]; }; then
	refuse "Python $pyversion ($py) is older than 3.11, which the pin check needs (python -P)" "$install_hint"
fi

# The program reads the requirements file itself (exact pins only, as
# scripts/docs_toolchain_pin_test.go holds it) and prints one line per pin
# that is missing or installed at another version.
pin_check='
import importlib.metadata as md, re, sys
bad = []
for raw in open(sys.argv[1], encoding="utf-8"):
    line = raw.split("#", 1)[0].strip()
    if not line:
        continue
    m = re.fullmatch(r"([A-Za-z0-9][A-Za-z0-9._-]*)==(\S+)", line)
    if not m:
        bad.append("%r is not an exact pin (name==version)" % line)
        continue
    name, pinned = m.groups()
    try:
        installed = md.version(name)
    except md.PackageNotFoundError:
        bad.append("%s==%s is not installed" % (name, pinned))
        continue
    if installed != pinned:
        bad.append("%s==%s is pinned, %s is installed" % (name, pinned, installed))
for b in bad:
    print(b)
sys.exit(1 if bad else 0)
'
if ! mismatches=$(${checker[@]+"${checker[@]}"} "$py" ${pyargs[@]+"${pyargs[@]}"} -P -B -c "$pin_check" "$req" 2>&1); then
	refuse "the docs toolchain ($py) does not match $req:" "$mismatches" "$install_hint"
fi

# 2. Build beside the tracked tree, from nothing, one run at a time.
if [ ! -d "$parent" ]; then
	mkdir -p "$parent"
	made_parent=1
fi
if mkdir "$lock" 2>/dev/null; then
	have_lock=1
	started=$(date -u +%Y-%m-%dT%H:%M:%SZ 2>/dev/null) || started=""
	printf 'pid %s\nstarted %s\n' "$$" "${started:-unknown}" >"$lock/owner"
else
	lock_refused=1
	read_owner
	pid=$owner_pid
	if [ -n "$pid" ]; then
		holder="it records pid $pid${owner_started:+, started $owner_started}"
		tell="\"kill -0 $pid\" fails when no such process exists (or it belongs to another user), and \"ps -p $pid -o command=\" shows whether it is still build-docs.sh"
	else
		if [ "$owner_state" = unreadable ]; then
			holder="its owner file cannot be read"
		else
			holder="it records no owner (a run of 0.29.306, one that is just starting, or one stopped as it began)"
		fi
		tell="no running build-docs.sh (\"ps -A -o pid,command | grep '[b]uild-docs'\") means it is stale"
	fi
	asides=()
	for aside in "$parent"/.html-build.*/previous; do
		if [ -d "$aside" ]; then
			asides+=("a run stopped between its two renames left the previous site at $aside: if $out is missing, or is not the site you expect, move it back (mv \"$aside\" \"$out\", after moving away whatever is at $out) before you remove the lock")
		fi
	done
	refuse "another build-docs run is going: it holds $lock; $holder" \
		"if no run is going, the lock is stale (a run killed with SIGKILL, or on a host that crashed, leaves it): $tell; remove it with: rm -rf \"$lock\"" \
		${asides[@]+"${asides[@]}"}
fi
build=$(mktemp -d "$parent/.html-build.XXXXXX")

mkdir "$build/pycache"
if ! PYTHONPYCACHEPREFIX="$build/pycache" "$sphinx" -E -W --keep-going -b html -d "$build/doctrees" "$docs" "$build/html"; then
	refuse "the build failed (its output is above); the tracked tree was not touched"
fi

# 3. Swap the result in.
if [ -e "$out" ]; then
	mv "$out" "$build/previous" || refuse "the previous $out could not be moved aside"
fi
if [ -e "$out" ] || [ -L "$out" ]; then
	refuse "something put a new $out in place after this run moved the previous one aside; this run's build is not moved in"
fi
if ! mv "$build/html" "$out"; then
	refuse "the new tree could not be moved into place"
fi
installed=1
made_parent=0
printf 'build-docs: %s rebuilt with Sphinx %s\n' "$out" "$have"
