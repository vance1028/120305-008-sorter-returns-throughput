# 外包分拣线的回流计件与峰时承诺

## 现场资料

lines 的 merge 为空时独立处理，slot 可被循环重用。sorter 的 passed 是通过脉冲，diverterAck 是执行器应答。chutes 的 docked 代表笼车实际交接；idIn 为扫码确认。orders 规定窗口和是否合包。manual 中 lift 表示已由人工取出物件。

slot 在一条线当前循环中有实际容量，aux 与主线无共用回流。客户窗口终点不包含在内。有身份的人工回执可释放对应侧的占用，不能凭其他包的交接算该包完成。

## 本地终端

使用 Node.js 24，所有设备、工位及订单标识均为合成数据。启动将监听回环地址的临时端口，并输出含 port 的 JSON。需要固定本地端口时使用第二个参数。多个终端可以分别启动，可从下列现场资料拆分出各自所需的数据流。

    node tools/station.mjs inputs.json
    npm test

本地通讯使用 TCP 和逐行 UTF-8 JSON。按流名读取的请求包含 op=read、stream、cursor、size。游标是从 0 开始的数组位置，页长取 1 至 100。替身回复 kind=page、stream、next、end、records。一页读取未推进其他连接，游标不是业务时间。

送入替身的指令包含 op=submit、id 和 data。终端把收到的内容写到自己的标准输出，并回 kind=receipt 及原 id。收讫仅表示消息抵达终端，业务行为及设备结果由对应来件证明。
