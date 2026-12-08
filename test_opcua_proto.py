import asyncio
import json
from asyncua import Server, Client, ua
from asyncua.common.methods import uamethod

async def main():
    server = Server()
    await server.init()
    server.set_endpoint("opc.tcp://127.0.0.1:14840/freeopcua/server/")
    server.set_server_name("Objective2-OPCUA-Target")

    idx = await server.register_namespace("http://objective2.telemetry.org")
    objects = server.nodes.objects

    target_obj = await objects.add_object(idx, "TargetReceiver")

    @uamethod
    def deliver_method(parent, payload_str):
        data = json.loads(payload_str)
        ack = {
            "acknowledged": True,
            "message_id": data.get("message_id"),
            "status": "RECEIVED_AND_STORED"
        }
        return json.dumps(ack)

    inarg = ua.Argument()
    inarg.Name = "Payload"
    inarg.DataType = ua.NodeId(ua.ObjectIds.String)
    inarg.ValueRank = -1
    inarg.ArrayDimensions = []
    inarg.Description = ua.LocalizedText("JSON payload string")

    outarg = ua.Argument()
    outarg.Name = "Ack"
    outarg.DataType = ua.NodeId(ua.ObjectIds.String)
    outarg.ValueRank = -1
    outarg.ArrayDimensions = []
    outarg.Description = ua.LocalizedText("JSON ACK string")

    await target_obj.add_method(idx, "Deliver", deliver_method, [inarg], [outarg])

    async with server:
        async with Client(url="opc.tcp://127.0.0.1:14840/freeopcua/server/") as client:
            obj = await client.nodes.root.get_child(["0:Objects", f"{idx}:TargetReceiver"])
            res = await obj.call_method(f"{idx}:Deliver", json.dumps({"message_id": "opcua-test-01"}))
            print("OPC UA Method call returned:", res)

if __name__ == "__main__":
    asyncio.run(main())
