# IBM's MQ client, without the parts ibm_mq_destination does not use (about 100 MB of 245).
# Unpacked in memory, so only the result is in the image.
RUN --mount=type=bind,source=@ARCHIVE@,target=/tmp/mq.tar.gz --mount=type=tmpfs,target=/tmp/mq \
    tar -xzf /tmp/mq.tar.gz -C /tmp/mq --no-same-owner \
 && genmqpkg_inctls=1 genmqpkg_inc32=0 genmqpkg_incsdk=0 /tmp/mq/bin/genmqpkg.sh -b /opt/mqm
ENV LD_LIBRARY_PATH=/opt/mqm/lib64
