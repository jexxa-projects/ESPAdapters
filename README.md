
[![Maven Test Build](https://github.com/jexxa-projects/ESPAdapters/actions/workflows/mavenBuild.yml/badge.svg)](https://github.com/jexxa-projects/ESPAdapters/actions/workflows/mavenBuild.yml)
[![Maven Central](https://img.shields.io/maven-central/v/io.jexxa.adapters/esp-adapters)](https://maven-badges.herokuapp.com/maven-central/io.jexxa.adapters/esp-adapters/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

# ESPAdapters


> [!IMPORTANT]
> **Due to its success and growing adoption, this project has graduated into [JexxaAdapters](https://github.com) (`adapter-esp` and `adapter-esp-test`). As a result, this repository is now archived.**


**ESPAdapters** is an extension for [Jexxa](https://www.jexxa.io/) and [JLegMed](https://github.com/jexxa-projects/JLegMed) that adds Event Stream Processing (ESP) capabilities.\
It provides templates and utilities for integrating event-driven architectures in JLegMed applications, leveraging common microservice and messaging patterns.

---

## 🚀 Features

- **Seamless integration** with Jexxa and JLegMed frameworks.
- **Event Stream Processing**: Consume, filter, and transform events in real time from Kafka.
- **Production-ready**: Compatible with cloud deployments and local development stacks.

---

## 🧡 Requirements

- Java **25+**
- IDE with **Maven** or **Gradle** support (IntelliJ, Eclipse, VS Code)

---

## 📦 Adding ESPAdapters to Your Jexxa-Project

**Maven:**

```xml
<dependency>
    <groupId>io.jexxa.adapters</groupId>
    <artifactId>esp-adapters-core</artifactId>
    <version>2.0.8</version>
</dependency>
```

**Gradle:**

```groovy
implementation "io.jexxa.adapters:esp-adapters-core:2.0.8"
```

Once the dependency is added, `ESPAdapters` is ready to use — no local build required.

---
## 📚 Resources

- [Jexxa Framework](https://github.com/jexxa-projects/Jexxa)
- [JLegMed Platform](https://github.com/jexxa-projects/JLegMed)
- [Event Stream Processing (Wikipedia)](https://en.wikipedia.org/wiki/Event_stream_processing)

---

## 📜 License
* Source code: [Apache 2.0 License](LICENSE) - see [TLDR legal](https://tldrlegal.com/license/apache-license-2.0-(apache-2.0))
* Documentation: [Creative Commons](https://creativecommons.org/licenses/by/4.0/)
* ©️ 2025 Michael Repplinger

