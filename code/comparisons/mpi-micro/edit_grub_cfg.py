#!/usr/bin/python3 -u

#
#
# (c) 2025 Regents of the University of Colorado
#
#

import subprocess as sp
import os
import tempfile
import shutil as sh
import sys

# finds the GRUB_CMDLINE_LINUX_DEFAULT param in /etc/default/grub,
# appends to it, then runs update-grub.

GRUB_CMDLINE_APPEND = [ "ipcmni_extend" ]
GRUB_FILE_PATH = "/etc/default/grub"
GRUB_VAR = "GRUB_CMDLINE_LINUX_DEFAULT"
SKIP_COUNT = 2 # edit the second occurrence of the variable

if __name__ == "__main__":
    if os.geteuid() != 0:
        print("Script must be run as root")
        sys.exit(1)

    # read grub cfg into a tempfile, edit, then overwrite
    with tempfile.TemporaryFile(mode='w+') as tfd:
        # get grub file contents
        grub_fd = open(GRUB_FILE_PATH)
        grub_lines = grub_fd.readlines()
        grub_fd.close()

        i = 0
        count = 0
        while count < SKIP_COUNT:
            if count > 0:
                tfd.write(grub_lines[i])
                i += 1
                print(f"Skipped instance {count} of {GRUB_VAR}")

            while i < len(grub_lines) and not grub_lines[i].startswith(GRUB_VAR):
                tfd.write(grub_lines[i])
                i += 1

            if not grub_lines[i].startswith(GRUB_VAR):
                print(f"Could not find key {GRUB_VAR}")
                sys.exit(1)
            count = count + 1

        # we have found the line. pull out the value segment
        vals = grub_lines[i].split('=', maxsplit=1)[1]
        if vals[0] != '"' or vals[-2:] != '"\n':
            print(f"Malformed value assignment: {vals}")
            sys.exit(1)

        # strip quotes and newline, then listize
        vals = vals[1:-2]
        if ' ' in vals:
            vals = vals.split(' ')
        else:
            vals = []

        updated = False
        for new_val in GRUB_CMDLINE_APPEND:
            if new_val in vals: continue
            updated = True
            vals.append(new_val)

        if not updated:
            print("All requested additions already present, no edit required")
            sys.exit(0)
        
        # reconstruct the line
        out_line = f'{GRUB_VAR}="{" ".join(vals)}"\n'
        tfd.write(out_line)

        # finish copying
        i += 1
        while i < len(grub_lines):
            tfd.write(grub_lines[i])
            i += 1

        tfd.flush()
        tfd.seek(0)

        # overwrite the original
        grub_fd = open(GRUB_FILE_PATH, 'w')
        sh.copyfileobj(tfd, grub_fd)
        grub_fd.close()
        
    # update grub
    sp.run([sh.which("update-grub")], check=True)

    sys.exit(0)
