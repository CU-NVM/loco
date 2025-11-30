#!/usr/bin/python -u

#
#
# (c) 2025 Regents of the University of Colorado
#
#

import fabric as ssh
import subprocess as sp
import shutil as sh
import tempfile
import os
import sys
import errno
import argparse
import lxml.etree as et
import glob

# your user name here
USER="ghodgki"

# desired hugepage counts
# changing the max has no effect
MIN_1GB_HUGEPAGES = 16
MAX_1GB_HUGEPAGES = 16
MIN_2MB_HUGEPAGES = 32768
MAX_2MB_HUGEPAGES = 37268

# kernel version with a packaged linux-tools
# must be newer than the default from the cloudlab image!
PERF_KERNEL_VER = "5.15.0-91-generic"

ULIMIT_MAX_FDS = 1048576 # this value is the hard limit

APT_DEPENDENCIES = [
    "libibverbs-dev",
    "libmlx4-1",
    "infiniband-diags",
    "ibutils",
    "ibverbs-utils",
    "rdmacm-utils",
    "perftest",
    "ibverbs-providers",
    "librdmacm-dev",
    "cmake",
    "software-properties-common",
    "automake",
    "autoconf",
    "libtool",
    "autotools-dev",
    "libhugetlbfs-bin",
    "libjemalloc2",
    "libjemalloc-dev",
    # Sherman deps
    "libboost-dev",
    "libboost-coroutine-dev",
    "memcached",
    "libmemcached-dev",
    "libabsl-dev",
    # allow perf to work on cloudlab
    "linux-tools-common",
    "linux-tools-" + PERF_KERNEL_VER,
    "linux-image-" + PERF_KERNEL_VER,
    "linux-headers-" + PERF_KERNEL_VER,
    "linux-modules-extra-" + PERF_KERNEL_VER,
    # OpenMPI deps
    "libucx-dev",
    "libfabric-dev",
    # Redis/memtier deps
    "libevent-openssl-2.1-7",
    "redis",
    "build-essential",
    "pkg-config",
    "zlib1g-dev",
    "libpcre3-dev",
    "libssl-dev",
    "libevent-dev",
]

KMOD_DEPENDENCIES = [
    "rdma_cm",
    "ib_uverbs",
    "rdma_ucm",
    "ib_umad",
    "mlx4_ib",
    "mlx4_en",
    "rdma_cm",
    "ib_cm",
    "iw_cm",
    "mlx5_ib",
    "ib_core",
    "ib_iser",
    "mlx4_core",
    "mlx5_core",
    "ib_ipoib",
    "iw_cxgb4"
]

EXTERNAL_BUILDS = {
    "ompi" : ("code/deps/ompi", "release"),
    "rpclib" : ("code/deps/rpclib", "lib"),
    "sherman" : ("code/comparisons/sherman", "release"),
    "mpi-micro" : ("code/comparisons/mpi-micro", "all"),
    "hcl" : ("code/comparisons/hcl", "hcl"),
    "redis" : ("code/comparisons/redis", "all")
}

ARGS=None

def install_deps (nodes, upgrade=False, hide=None): 
    echo = not bool(hide)
    
    print("Installing apt dependencies...", flush=True, end='')
    nodes.sudo("apt update", hide=hide, echo=echo)
    if upgrade:
        nodes.sudo("apt upgrade -y", hide=hide, echo=echo)
    nodes.sudo(f"apt install -y {' '.join(APT_DEPENDENCIES)}", hide=hide, echo=echo)
    print("done.\nInserting kernel modules...", flush=True, end='')

    for kmod in KMOD_DEPENDENCIES:
        nodes.sudo(f"modprobe {kmod}", hide=hide, echo=echo)
    print("done.", flush=True)


# To run over IB, we need to get IB"addresses, which are not resolvable over IP
# note that ib_ipdev should be the name reported by `ip a` (not the one used by RDMA code)
def configure_ib_net (nodes, ib_ipdev, hide=None):
    echo = not bool(hide)
    
    i = 0
    host_list = []
    print(f"\nAssigning IB addresses from {ib_ipdev}:")
    # use the address resolved by fi_info, in the format it likes
    # this should work as long as we are the only users of the HCA
    info_cmd = (f"fi_info -v -p verbs -t FI_EP_MSG -d {ib_ipdev}" 
        " | grep 'src_addr: fi_sockaddr_ib' | cut -d / -f 3")
    for nd in nodes:        
        res = nd.run(info_cmd, hide=hide, echo=echo)
        ib_addr = res.stdout[:-1] # trim newline
        print(f"\t{nd.host} => {ib_addr}")
        host_list.append(ib_addr) 

    return host_list

def setup_env (nodes, node_ids, root_node, all2all=False, hide=None):
    echo = not bool(hide)
    print("Configuring systems...", flush=True, end='')
    for nd in nodes:
        nd.sudo(f"usermod -s /bin/bash {nd.user}", hide=hide, echo=echo)

    # allow unlimited memlock
    PAM_FILE = "loco.conf"
    nodes.sudo("chmod -R g+xw /etc/security/limits.d", hide=hide, echo=echo)
    try: 
        nodes.sudo(f"echo -e '* hard memlock unlimited\n* soft memlock unlimited' \
            >> /etc/security/limits.d/{PAM_FILE}", hide=hide, echo=echo)
    except ssh.exceptions.GroupException as errs:
        nodes.close()
        nodes.sudo(f"echo -e '* hard memlock unlimited\n* soft memlock unlimited' \
            >> /etc/security/limits.d/{PAM_FILE}", hide=hide, echo=echo)
       
    nodes.sudo("chmod -R g-xw /etc/security/limits.d", hide=hide, echo=echo)

    # configure hugepages
    nodes.sudo(f"hugeadm --pool-pages-min 1GB:{MIN_1GB_HUGEPAGES}", hide=hide, echo=echo)
    nodes.sudo(f"hugeadm --pool-pages-max 1GB:{MAX_1GB_HUGEPAGES}", hide=hide, echo=echo)
    nodes.sudo(f"hugeadm --pool-pages-min 2MB:{MIN_2MB_HUGEPAGES}", hide=hide, echo=echo)
    nodes.sudo(f"hugeadm --pool-pages-max 2MB:{MAX_2MB_HUGEPAGES}", hide=hide, echo=echo)
    
    # get latest toolchain packages
    GCC_VERSION = 12 # for 22.04
    nodes.sudo("add-apt-repository ppa:ubuntu-toolchain-r/test -y", hide=hide, echo=echo)
    nodes.sudo(f"apt install -y gcc-{GCC_VERSION} g++-{GCC_VERSION}", hide=hide, echo=echo)
    nodes.sudo(f"update-alternatives --install /usr/bin/gcc gcc /usr/bin/gcc-{GCC_VERSION} 60 " 
                  + f"--slave /usr/bin/g++ g++ /usr/bin/g++-{GCC_VERSION}", hide=hide, echo=echo)

    # setup passwordless inter-node ssh, only from root node unless all2all is set
    local_key_path = tempfile.mkdtemp()
    keys = {}
    for nd in nodes:
        nd.run("mkdir -p ~/.ssh", hide=hide, echo=echo)
        if nd == root_node or all2all:
            keyname = f"cl_{nd.host.split('.')[0]}_id_ed25519"
            key_remote = f"/users/{nd.user}/.ssh/id_ed25519"
            key_local = os.path.join(local_key_path, keyname)
            if nd not in keys:
                # avoid interactive overwrite prompt
                nd.run(f"rm -f ~/.ssh/{keyname}*", hide=hide, echo=echo)
                nd.run(f"ssh-keygen -t ed25519 -f ~/.ssh/id_ed25519 -q -N ''",
                    hide=hide, echo=echo)
                nd.get(key_remote, key_local)
                nd.get(key_remote + ".pub", key_local + ".pub")
            keys[nd] = key_local
    
    outs = None if hide is None else sp.DEVNULL
    for knd, key_local in keys.items():
        for nd in nodes:
            if nd != knd:
                # send the keys from the local node,
                # because it already has ssh access
                copy_cmd = [ 
                    sh.which("ssh-copy-id"), "-i", (key_local + ".pub"),
                    "-o", "StrictHostKeyChecking=accept-new",
                    f"{nd.user}@{nd.host}"
                ]
                sp.run(copy_cmd, check=True, stdout=outs, stderr=outs)
                # ensure knd has nd in its known host/key list
                knd.run(
                    (f"ssh -o StrictHostKeyChecking=accept-new node{node_ids[nd]} " 
                     "hostname"),
                     hide=hide, echo=echo
                )

    sh.rmtree(local_key_path)
    print("done.", flush=True)   

def put_node_list(remote_path, nodes, node_ids, 
                  mpi=False, filename="in.txt"):
    print(f"Populating {'MPI' if mpi else 'LOCO'} node lists...",
        end='', flush=True)

    for nd in nodes:
        home_dir = f"/home/{nd.user}" if ARGS['genuen'] else f"/users/{nd.user}"
        rp = remote_path.replace('~', home_dir, 1) # sftp does not expand ~
        with nd.sftp().open(os.path.join(rp, filename), mode='w') as list_fd:
            if not mpi:
                list_fd.write(f"{node_ids[nd]}\n")
            for nnd in nodes:
                if mpi:
                    hostname = "localhost" if nnd == nd else f"node{node_ids[nnd]}"
                    list_fd.write(f"{hostname}\n")
                else:
                    list_fd.write(f"node{node_ids[nnd]}\n")
            list_fd.flush()
    print("done.", flush=True)

EXCLUDE_PATTERNS = ["bin", "obj", "*.a", "*.so", "*.o", ".*.swp", "in.txt"]
REPO_PATH = os.path.realpath(os.path.join(os.path.dirname(__file__), ".."))
def sync_repo_dir(nodes, repo_relpath, make_args=None, hide=None):
    echo = not bool(hide)

    local_path = os.path.realpath(os.path.join(REPO_PATH, repo_relpath)) + '/'
    if not os.path.exists(local_path):
        raise RuntimeError(f"Path {local_path} does not exist!")
    remote_path = os.path.join("~", repo_relpath)

    print(f"Syncing {local_path} to {remote_path}...", flush=True, end='')

    nodes.run(f"mkdir -p {remote_path}", hide=hide, echo=echo)

    # rsync is faster than sftp provided by fabric
    rsync_cmd = [
        sh.which("rsync"),
        "-acz",
        "--delete",
        "--force",
        "-e",
        'ssh -o StrictHostKeyChecking=accept-new'
    ]
    if echo: rsync_cmd[1] += "vh"
    
    for pat in EXCLUDE_PATTERNS:
        rsync_cmd += ["--exclude", pat]

    rsync_cmd += [local_path]
    outs = None if hide is None else sp.DEVNULL
    rsyncs = [ sp.Popen(rsync_cmd + [f"{nd.user}@{nd.host}:{remote_path}"], 
                        stdout=outs, stderr=outs) for nd in nodes ]
    
    for proc in rsyncs:
        proc.wait()
        if (proc.returncode != 0):
            raise RuntimeError(f"Rsync from {proc.args[-2]} to {proc.args[-1]} failed!")
    
    print("done.", flush=True)

    if make_args is not None:
        print(f"Running 'make {make_args}' in {remote_path}...", flush=True, end='')
        nodes.run(f"make -C {remote_path} {make_args}", hide=hide, echo=echo)
        print("done.", flush=True)

def genuen_sync_repo_dir(nodes, node_ids, repo_relpath, make_args=None, hide=None):
    outs = sp.DEVNULL if hide else None
    remote_path = os.path.join("~", repo_relpath)
    local_path = os.path.join(REPO_PATH, repo_relpath)

    if make_args:
        print("Cross-compiling locally...", flush=True, end='')
        make_cmd = [
            sh.which("make"),
            "-C",
            local_path
        ] + make_args.split(' ')
        sp.run(make_cmd, check=True, stdout=outs, stderr=outs)
        print("done.")

    print("Compressing compiled code...", flush=True, end='')
    archive_name = repo_relpath.replace('/', '_') + ".tar.xz"
    tar_cmd = [
        sh.which("tar"),
        "cJf",
        archive_name,
        "-C",
        REPO_PATH,
        repo_relpath
    ]
    tar_env = os.environ 
    tar_env['XZ_OPT'] = '-9'
    if hide is None:
        tar_cmd[1] = 'v' + tar_cmd[1]
        
    res = sp.run(tar_cmd, env=tar_env, stdout=outs, stderr=outs)

    # no rsync on remote :(
    print("done.\nSending compiled code to remotes...", flush=True, end='')
    nodes.run(f"rm -rf {remote_path}", hide=hide)
    nodes.put(archive_name)
 
    print("done.\nDecompressing at remotes...", flush=True, end='')
    nodes.run(f"tar xvJf {archive_name} -C ~", hide=hide)
    nodes.run(f"rm ~/{archive_name}", hide=hide)
    sp.run(["rm", archive_name], stdout=outs, stderr=outs)
    print("done.")

    # always send node list, since we delete it above
    put_node_list(remote_path, nodes, node_ids)

def hosts_from_cmdline (base, prefixes):
    return [ f"{pfx}.{base}" for pfx in prefixes ]

def hosts_from_manifest (manifest_path, max_node = None):
    mf_xml = et.parse(manifest_path).getroot()
    hosts = []
    for nd in mf_xml.findall('xmlns:node', { 'xmlns' : mf_xml.nsmap[None] }):
        comp_id = nd.attrib['component_id'] 
        id_comp = comp_id.split('+')
        host = f"{id_comp[3]}.{id_comp[1]}"
        # do not include switches in the host list
        if not host.startswith("ualloc"):
            hosts.append(host)
    if max_node is not None:
        return hosts[:max_node]
    else:
        return hosts

def genuen_hosts():
    return [ "10.1.11.111", "10.1.11.112", "10.1.11.113", "10.1.11.114",
                "10.1.11.115", "10.1.11.116"]

def connect_to_hosts(hosts, user, keyfile, max_host, verbose=True):
    if len(hosts) == 0:
        raise RuntimeError("No hosts to connect to!")

    if max_host is None:
        max_host = len(hosts)
    hosts = hosts[:max_host]

    if verbose:
        print("Connecting to nodes: ", flush=True)
    node_l = []
    node_ids = {}
    i = 0
    # args passed to Paramiko connect
    conn_args = {}
    if keyfile is not None:
        keyfile = os.path.expanduser(keyfile)
        if not os.path.exists(keyfile):
            raise RuntimeError(f"Cannot find private key at {keyfile}!")
        conn_args["key_filename"] = keyfile
        conn_args["password"] = ""

    for host in hosts:
        if verbose:
            print(f"\tnode{i} @ {host}...", flush=True, end='')
        nd = ssh.Connection(host, user=user, port=22, connect_kwargs=conn_args)
        nd.open() # fail here on bad addresses
        node_ids[nd] = i
        node_l.append(nd)
        if verbose:
            print("done.", flush=True)
        i += 1
    nodes = ssh.ThreadingGroup.from_connections(node_l)
    return nodes, node_ids

def make_parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--verbose", "-v", action='store_true', default=False,
        help='Print the output of remote commands')
    parser.add_argument("--sync-only", "-s", action='store_true', default=False,
        help='Just resync and rebuild code, do not install dependencies or setup env')
    parser.add_argument("--make", "-M", type=str, default="", metavar='MAKE_ARGS',
        help="Targets to pass to make")
    parser.add_argument("--nomake", "-N", action='store_true', default=False,
        help="Do not build anything")
    parser.add_argument("--user", "-u", type=str, default=USER,
        help=f"Override hard-coded user [{USER}]")
    parser.add_argument("--relist", "-l", action='store_true', default=False,
        help="Normally, -s/--sync-only disables sending the node list. This re-enables it.")
    parser.add_argument("--manifest", type=str, default=None,
        help="Cloudlab manifest providing hostnames")
    parser.add_argument("--genuen", action='store_true', default=False,
        help="Use the hard-coded host list for the Genuen cluster")
    parser.add_argument("--num-hosts", "-n", type=int, default=None,
        help="Maximum number of nodes to use (in host list order)")
    parser.add_argument("--ib-dev", "-I", type=str, default=None,
        help="Specify an infiniband device to set up, by interface name")
    parser.add_argument("--comparisons", action='store_true', default=False,
        help="Also deploy comparison software")
    parser.add_argument("--ext", action='append', metavar="<key>",
        help="Deploy a specific piece of third-party software, using key from EXTERNAL_BUILDS")
    parser.add_argument("--ext-all", action='store_true', default=False,
        help="Deploy all third-party software specified in EXTERNAL_BUILDS")
    parser.add_argument("--command", "-C", type=str, default=None,
        metavar="<command>",
        help="Run a single command in all remote shells")
    parser.add_argument("--all2all", action='store_true', default=False,
        help="Allow ssh between any pair of cluster nodes")

    parser.add_argument("url-base", type=str, nargs='?',
        metavar="<URL base ((*.cloudlab.us))>")
    parser.add_argument("url-prefixes", type=str, nargs='*',
        metavar="<node prefix>")
    
    args = vars(parser.parse_args())

    if args['manifest']: 
        if args['url-base']:
            print("Cannot pass a manifest together with command line hostnames")
            parser.print_help()
            sys.exit(1)
    elif args['genuen']:
        if args['ib_dev']:
            print("No IB at Genuen")
            parser.print_help()
            sys.exit(1)

        if args['manifest'] or args['url-base']:
            print("Cannot pass a manifest or command line hosts with option --genuen")
            parser.print_help()
            sys.exit(1)

        if args['user'] != USER:
            print("Note: Option --genuen overrides selected username with 'admin'")
        args['user'] = "admin"

        # default Genuen build target
        if args['make'] == '':
            args['make'] = "nilrt-cross"

        if not args['sync_only']:
            print("Note: Option --genuen automatically selects --sync-only")
            args['sync_only'] = True
    else:
        if not args['url-base']:
            print("Must provide hostnames either from a manifest or as arguments")
            parser.print_help()
            sys.exit(1)
        elif not args['url-prefixes']:
            print("At least one node prefix required")
            parser.print_help()
            sys.exit(1)

    if args['num_hosts'] is not None and args['num_hosts'] <= 0:
        print("The number of hosts must be positive")
        parser.print_help()
        sys.exit(1)
    
    return args

if __name__ == "__main__":
    
    ARGS = make_parse_args()

    if ARGS['ext_all']:
        ext_builds = list(EXTERNAL_BUILDS.keys())
        if ARGS['ext'] is not None:
            print("Note: the --ext-all flag overrides any use of --ext.")
    elif ARGS['ext'] is not None:
        ext_builds = ARGS['ext']
    else:
        ext_builds = []

    put_mpi_nodelist = False
    if "ompi" in ext_builds:
        print("Note: building ompi automatically selects --all2all, for mpirun")
        ARGS['all2all'] = True
        put_mpi_nodelist = True

    if ARGS['relist']:
        put_mpi_nodelist = True

    # connect to nodes
    keyfile = None
    if ARGS['manifest']:
        hosts = hosts_from_manifest(ARGS['manifest'])
    elif ARGS['genuen']:
        hosts = genuen_hosts()
        keyfile = "~/.ssh/id_genuen"
    else:
        hosts = hosts_from_cmdline(ARGS['url-base'], ARGS['url-prefixes'])
    nodes, node_ids = connect_to_hosts(hosts, ARGS['user'], keyfile, ARGS['num_hosts'])

    node0 = None
    for nd in nodes:
        if node_ids[nd] == 0:
            node0 = nd
            break

    # do work
    hide = None if ARGS['verbose'] else 'both'
    if ARGS['command'] is not None:
        print(f"Running '{ARGS['command']}' on all nodes..", flush=True, end='')
        nodes.run(ARGS['command'], hide=hide)
        print("done.")
        sys.exit(0)

    if not ARGS['sync_only']:
        install_deps(nodes, upgrade=True, hide=hide)
        setup_env(nodes, node_ids, node0, all2all=ARGS['all2all'], hide=hide)
 
    if ARGS['ib_dev'] is not None:
        configure_ib_net(nodes, ARGS['ib_dev'], hide=hide)

    for ext in ext_builds:
        if not ext in EXTERNAL_BUILDS.keys():
            print(f"Unknown external build {ext}")
            sys.exit(1)
        make_arg = None if ARGS['nomake'] else EXTERNAL_BUILDS[ext][1]
        path = EXTERNAL_BUILDS[ext][0]
        sync_repo_dir(nodes, path, make_args=make_arg, hide=hide)

    if put_mpi_nodelist:
        put_node_list("~", nodes, node_ids, 
                      mpi=True, filename="mpi-hosts.txt")

    make_arg = None if ARGS['nomake'] else ARGS['make']
    put_list = None if ARGS['sync_only'] and not ARGS['relist'] else node_ids

    if ARGS['genuen']:
        # this function also takes care of the node list, since it always has to be regenerated
        genuen_sync_repo_dir(nodes, node_ids, "code/loco", make_args = make_arg, hide=hide)
    else:
        sync_repo_dir(nodes, "code/loco", make_args = make_arg, hide=hide)
        if put_list is not None:
            put_node_list("code/loco", nodes, node_ids)

    nodes.close()
    # sometimes fabric/paramiko leaves echo unset when it's done, fix it here
    sp.run([sh.which("stty"), "echo"], check=True)

