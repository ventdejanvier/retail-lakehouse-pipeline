#!/bin/bash

# 1. Require a per-clone keypair mounted from the ignored .local directory.
if [ ! -f /home/hadoop/.ssh/id_rsa ]; then
    echo "Missing SSH key. Generate .local/ssh/id_rsa and mount it before starting Docker." >&2
    exit 1
fi

# 2. Khởi động dịch vụ SSH (quyền root)
/usr/sbin/sshd

# 3. Đòi lại quyền sở hữu thư mục SSH cho user hadoop (VĨNH VIỄN)
chown -R hadoop:hadoop /home/hadoop/.ssh
chmod 700 /home/hadoop/.ssh
chmod 600 /home/hadoop/.ssh/id_rsa
chmod 644 /home/hadoop/.ssh/id_rsa.pub
chmod 600 /home/hadoop/.ssh/authorized_keys

# 4. SỬA LỖI QUYỀN VOLUME (BẮT BUỘC để không bị Access Denied)
# Lệnh này giúp user hadoop luôn có quyền ghi vào folder mount từ Windows
chown -R hadoop:hadoop /opt/hadoop/data
chmod -R 755 /opt/hadoop/data

# 5. Duy trì container chạy ngầm
tail -f /dev/null