# Vagrantfile — Topologia Multi-VM Distribuída InterSCity Hospitalar (8 VMs)
# Sub-rede Privada: 192.168.56.0/24

Vagrant.configure("2") do |config|
  config.vm.box = "ubuntu/jammy64"

  nodes = [
    { name: "vm-rabbitmq",     ip: "192.168.56.11", cpus: 2, mem: 1024, role: "rabbitmq" },
    { name: "vm-gateway",      ip: "192.168.56.12", cpus: 2, mem: 1024, role: "gateway" },
    { name: "vm-cataloguer",   ip: "192.168.56.13", cpus: 1, mem: 1024, role: "cataloguer" },
    { name: "vm-collector",    ip: "192.168.56.14", cpus: 2, mem: 2048, role: "collector" },
    { name: "vm-adaptor",      ip: "192.168.56.15", cpus: 2, mem: 1024, role: "adaptor" },
    { name: "vm-discoverer",   ip: "192.168.56.16", cpus: 1, mem: 512,  role: "discoverer" },
    { name: "vm-actuator",     ip: "192.168.56.17", cpus: 1, mem: 512,  role: "actuator" },
    { name: "vm-cliente",      ip: "192.168.56.10", cpus: 2, mem: 1024, role: "client" }
  ]

  nodes.each do |n|
    config.vm.define n[:name] do |node|
      node.vm.hostname = n[:name]
      node.vm.network "private_network", ip: n[:ip]
      node.vm.provider "virtualbox" do |vb|
        vb.cpus = n[:cpus]
        vb.memory = n[:mem]
      end
      node.vm.provision "shell", inline: <<-SHELL
        apt-get update -qq
        apt-get install -y -qq python3 python3-pip python3-venv curl
        echo "VM #{n[:name]} (#{n[:ip]}) pronta para papel: #{n[:role]}"
      SHELL
    end
  end
end
