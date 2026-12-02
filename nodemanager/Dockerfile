# Image Hadoop 3.4.1 + Python 3 untuk menjalankan mapper/reducer Hadoop Streaming.
# Image dasar berbasis CentOS 7 (sudah EOL), jadi repositori diarahkan ke vault.centos.org.
FROM apache/hadoop:3.4.1

USER root

RUN sed -i -e 's/mirror.centos.org/vault.centos.org/g' \
           -e 's/^#baseurl=/baseurl=/g' \
           -e 's/^mirrorlist=/#mirrorlist=/g' /etc/yum.repos.d/CentOS-*.repo \
    && yum install -y python3 \
    && yum clean all \
    && rm -rf /var/cache/yum
