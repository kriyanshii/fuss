#!/bin/sh
set -eu

node=$1
data_dir=$2
binary=$3
rpc_port=$4
serf_port=$5
http_port=$6
rpc_proxy=$7
http_proxy=$8
serf0=$9
serf1=${10}
serf2=${11}

# Keep launcher files beside Nomad's state directory. Exec preserves the PID
# Fuss uses to attribute RPC sockets and to signal this node.
config="${data_dir}.hcl"
cat > "$config" <<HCL
name                 = "node-${node}"
data_dir             = "${data_dir}"
bind_addr            = "127.0.0.1"
disable_update_check = true

ports {
  http = ${http_port}
  rpc  = ${rpc_port}
  serf = ${serf_port}
}

advertise {
  http = "${http_proxy}"
  rpc  = "${rpc_proxy}"
  serf = "127.0.0.1:${serf_port}"
}

server {
  enabled          = true
  bootstrap_expect = 3

  server_join {
    retry_join = [
      "127.0.0.1:${serf0}",
      "127.0.0.1:${serf1}",
      "127.0.0.1:${serf2}",
    ]
    retry_interval = "1s"
  }
}

client {
  enabled = false
}

consul {
  auto_advertise   = false
  server_auto_join = false
  client_auto_join = false
}
HCL

exec "$binary" agent "-config=$config"
