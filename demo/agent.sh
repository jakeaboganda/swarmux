#!/bin/sh
# A scripted stand-in for an AI coding agent, used to record the README demo.
# It reads some files, asks for permission, does the work, then takes commands.
task=${1:-fix the flaky login test}

step() {
    printf '  \033[2m%s\033[0m\n' "$1"
    sleep "${2:-0.5}"
}

printf '\033[1;36m* demo-agent\033[0m  %s\n\n' "$task"
step 'reading src/session.rs'
step 'reading tests/login.rs'
step 'planning the change' 0.9
printf '\n  Edit \033[1msrc/session.rs\033[0m  \033[32m+12\033[0m \033[31m-3\033[0m\n'
printf '  Allow this edit? (y/n) '
read -r answer
case $answer in
y*)
    step 'applying edit'
    for n in 1 2 3 4 5 6 7 8; do
        step "running tests ($((n * 3))/24)" 0.8
    done
    printf '  \033[32m24 tests passed\033[0m\n'
    ;;
*)
    printf '  \033[33mskipped\033[0m\n'
    ;;
esac

while printf '\n> ' && read -r command; do
    case $command in
    '') ;;
    *) printf '  \033[2mok:\033[0m %s\n' "$command" ;;
    esac
done
