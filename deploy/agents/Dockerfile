# 12 mode 通用 LLM Agent 镜像：在 all-in-one 编排层镜像上加 C6 适配器与入口。
#
# 基础镜像已装好编排层 agent 的全部依赖（含 aio-pika 10.2.3，与 iqe_c6_trace 声明的
# aio-pika<10 冲突）；C6 适配器只依赖标准库，所以直接把包拷进 site-packages，
# 不走 pip，避开 --no-deps 与版本解析。
#
# 运行时（node+dsh / codex / dsh profile）与模型配置都不进镜像：
# node、profile、codex 由 compose 只读挂载，模型 patch/config 由 start.sh 生成。
FROM local/iqe-allinone:develop-20261207-1502-3d77930

COPY iqe_c6_trace /usr/local/lib/python3.12/site-packages/iqe_c6_trace
COPY entrypoint.py mode_profiles.py start.sh /opt/agent/
RUN chmod +x /opt/agent/start.sh

WORKDIR /opt/agent
ENTRYPOINT ["/opt/agent/start.sh"]
