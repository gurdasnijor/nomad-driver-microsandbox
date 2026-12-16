job "msb-probe" {
  type        = "service"
  datacenters = ["lab"]
  group "vm" {
    restart {
      attempts = 0
      mode     = "fail"
    }
    reschedule {
      attempts  = 0
      unlimited = false
    }
    shutdown_delay = "1s"
    network {
      mode = "host"
      port "second" {
        host_network = "loopback"
      }
      port "http" {
        host_network = "loopback"
      }
    }
    service {
      name     = "msb-probe"
      provider = "nomad"
      port     = "http"
      check {
        type     = "http"
        path     = "/"
        interval = "2s"
        timeout  = "1s"
      }
    }
    volume "data" {
      type            = "host"
      source          = "managed-workspace"
      access_mode     = "single-node-single-writer"
      attachment_mode = "file-system"
    }
    volume "fixed" {
      type      = "host"
      source    = "readonly"
      read_only = true
    }
    task "guest" {
      driver = "microsandbox"
      volume_mount {
        volume      = "data"
        destination = "/work"
      }
      volume_mount {
        volume      = "fixed"
        destination = "/fixed"
        read_only   = true
      }
      config {
        image   = "busybox:1.37.0"
        cpus    = 1
        memory  = 512
        ports   = ["${NOMAD_HOST_PORT_http}:8080", "${NOMAD_HOST_PORT_second}:9090"]
        network = "public-only"
        command = ["/bin/sh", "-ec", <<-CMD
          trap 'echo TERM >/work/term; exit 0' TERM
          echo "$NOMAD_ALLOC_ID" >> /work/allocations
          cat /fixed/marker
          echo stderr-only >&2
          mkdir -p /tmp/www
          boot=$(cat /proc/sys/kernel/random/boot_id)
          echo "BOOT $boot PID $$"
          uname -a
          echo $$ >/tmp/mainpid
          /bin/busybox httpd -p 8080 -h /tmp/www
          /bin/busybox httpd -p 9090 -h /tmp/www
          i=0
          while test ! -e /tmp/end; do
            i=$((i+1))
            echo "$boot $$ $i" >/tmp/beat
            mv /tmp/beat /tmp/www/index.html
            echo "HEARTBEAT $i"
            sleep 1
          done
          echo "ending probe" >&2
          echo "PROBE EXIT"
          exit 17
        CMD
        ]
        stop_on_exit = true
      }
      resources {
        cpu    = 500
        memory = 640
      }
    }
  }
}
