"""Fetch the four additional jars used with the PySpark 4.0.1 distribution."""
import hashlib
import sys
import tempfile
from pathlib import Path
from urllib.request import urlopen

JARS = [
    ("org.apache.spark","spark-sql-kafka-0-10_2.13","4.0.1","a9c5366a61087e7e7ff903c3dc160e80b33d2ea04d365e0795cc4a58befc3a16"),
    ("org.apache.spark","spark-token-provider-kafka-0-10_2.13","4.0.1","adaf5b803fdffc4d8d95dad73c11d26f991e590d81ce1b31aa429595aa1c4733"),
    ("org.apache.kafka","kafka-clients","3.9.1","7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9"),
    ("org.apache.commons","commons-pool2","2.12.0","6d3bd18df8410f3e31b031aca582cc109342358a62a2759ebd0c4cdf30d06f8b"),
]

def fetch(folder):
    folder.mkdir(parents=True, exist_ok=True)
    for group, artifact, version, digest in JARS:
        name = f"{artifact}-{version}.jar"
        path = folder / name
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            url = f'https://repo.maven.apache.org/maven2/{group.replace(".", "/")}/{artifact}/{version}/{name}'
            with urlopen(url, timeout=90) as response:
                data = response.read()
            if hashlib.sha256(data).hexdigest() != digest:
                raise ValueError(f"Unexpected checksum for {name}")
            with tempfile.NamedTemporaryFile(dir=folder, delete=False) as tmp:
                tmp.write(data)
            Path(tmp.name).replace(path)
        yield str(path.resolve())

if __name__ == "__main__":
    print(",".join(fetch(Path(sys.argv[1]))))
