/***********************************************************************
 * Copyright (c) 2013-2025 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.geotools.tools.data

import org.junit.runner.RunWith
import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect
import org.locationtech.geomesa.utils.io.WithClose
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.jar.{JarEntry, JarOutputStream}
import scala.sys.process.Process

@RunWith(classOf[JUnitRunner])
class PostgisPartitionVersionCommandTest extends Specification {

  "partition-version" should {
    "print the version from the JAR that supplied the dialect even if another descriptor appears first" in {
      val first = Files.createTempFile("metadata-only", ".jar")
      val loaded = Files.createTempFile("loaded-dialect", ".jar")
      val dialect = classOf[PartitionedPostgisDialect]
      val classFile = dialect.getName.replace('.', '/') + ".class"

      def writeJar(path: Path, version: String, includeDialect: Boolean): Unit =
        WithClose(new JarOutputStream(Files.newOutputStream(path))) { jar =>
          if (includeDialect) {
            jar.putNextEntry(new JarEntry(classFile))
            WithClose(dialect.getResourceAsStream("/" + classFile))(_.transferTo(jar))
            jar.closeEntry()
          }
          val metadata = "META-INF/maven/org.locationtech.geomesa/geomesa-gt-partitioning_2.13/pom.properties"
          jar.putNextEntry(new JarEntry(metadata))
          jar.write(s"version=$version\n".getBytes(StandardCharsets.UTF_8))
          jar.closeEntry()
        }

      try {
        writeJar(first, "5.4.0", includeDialect = false)
        writeJar(loaded, "5.4.0-cbc2.1", includeDialect = true)
        val testClasspath = sys.props.getOrElse("surefire.test.class.path", sys.props("java.class.path"))
        val classpath = Seq(first.toString, loaded.toString, testClasspath).mkString(File.pathSeparator)
        val java = Paths.get(sys.props("java.home"), "bin", "java").toString
        val runner = "org.locationtech.geomesa.geotools.tools.GeoToolsRunner"
        Process(Seq(java, "-cp", classpath, runner, "partition-version")).!! mustEqual
            s"5.4.0-cbc2.1${System.lineSeparator()}"
      } finally {
        Files.deleteIfExists(first)
        Files.deleteIfExists(loaded)
      }
    }
  }
}
