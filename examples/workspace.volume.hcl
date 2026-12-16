name      = "managed-workspace"
namespace = "default"
type      = "host"
plugin_id = "mkdir"
constraint {
  attribute = "${node.unique.name}"
  value     = "CHANGE-ME"
}
capability {
  access_mode     = "single-node-single-writer"
  attachment_mode = "file-system"
}
parameters {
  uid  = "1100"
  gid  = "1100"
  mode = "0700"
}
