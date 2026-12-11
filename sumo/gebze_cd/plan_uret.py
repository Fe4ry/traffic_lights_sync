import xml.etree.ElementTree as ET

net_file = "koridor.net.xml"
out_file = "tls_plans.add.xml"

tree = ET.parse(net_file)
net_root = tree.getroot()

add_root = ET.Element("additional")

plan_ayarlari = {
    "dengeli":   {"ana": "35", "yan": "25", "sari": "4"},
    "ana_cadde": {"ana": "55", "yan": "15", "sari": "4"},
    "yan_yol":   {"ana": "25", "yan": "35", "sari": "4"},
}
# deneme 123
bulunan_tls = []

for tl in net_root.findall("tlLogic"):
    tls_id = tl.get("id")
    if tls_id not in ["TLS_1", "TLS_2", "TLS_3"]:
        continue

    bulunan_tls.append(tls_id)
    fazlar = tl.findall("phase")

    for plan_adi, sureler in plan_ayarlari.items():
        yeni_tl = ET.SubElement(add_root, "tlLogic", {
            "id": tls_id,
            "type": "static",
            "programID": plan_adi,
            "offset": "0"
        })

        yesil_sirasi = 0
        for faz in fazlar:
            state = faz.get("state", "")
            orijinal_sure = float(faz.get("duration", "0"))

            if "y" in state.lower():
                dur = sureler["sari"]
            elif "g" in state.lower():
                if orijinal_sure <= 10:
                    dur = str(int(orijinal_sure))
                else:
                    dur = sureler["ana"] if yesil_sirasi == 0 else sureler["yan"]
                    yesil_sirasi += 1
            else:
                dur = faz.get("duration", "5")

            ET.SubElement(yeni_tl, "phase", {
                "duration": dur,
                "state": state
            })

ET.indent(add_root, space="    ")
ET.ElementTree(add_root).write(out_file, encoding="utf-8", xml_declaration=True)

print("Bulunan kavsaklar:", sorted(bulunan_tls))
print(f"Basarili! {out_file} dosyasi guncellendi.")