ui            = false
disable_mlock = true
log_level     = "warn"

listener "tcp" {
  address         = "0.0.0.0:8200"
  cluster_address = "0.0.0.0:8201"
  tls_disable     = 1
}

storage "raft" {
  path                         = "/openbao/file"
  performance_multiplier       = 1
  autopilot_reconcile_interval = "2s"
  autopilot_update_interval    = "1s"

  retry_join {
    leader_api_addr = "http://bao1:8200"
  }
  retry_join {
    leader_api_addr = "http://bao2:8200"
  }
  retry_join {
    leader_api_addr = "http://bao3:8200"
  }
}

seal "static" {
  current_key_id = "savescum-static-1"
  current_key    = "file:///openbao/config/unseal.key"
}
