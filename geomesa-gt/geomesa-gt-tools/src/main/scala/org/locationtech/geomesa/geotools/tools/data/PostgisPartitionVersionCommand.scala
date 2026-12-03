/***********************************************************************
 * Copyright (c) 2013-2025 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.geotools.tools.data

import com.beust.jcommander.Parameters
import org.locationtech.geomesa.gt.partition.postgis.dialect.PartitionedPostgisDialect
import org.locationtech.geomesa.tools.Command
import org.locationtech.geomesa.tools.Command.CommandException
import org.locationtech.geomesa.utils.io.WithClose

import java.io.File
import java.util.Properties
import java.util.jar.JarFile
import scala.collection.JavaConverters._

class PostgisPartitionVersionCommand extends Command {

  override val name = "partition-version"
  override val params = new PartitionVersionParams

  override def execute(): Unit = {
    val source = Option(classOf[PartitionedPostgisDialect].getProtectionDomain.getCodeSource)
        .map(_.getLocation).getOrElse(throw new CommandException("Unknown code source for the partitioning dialect"))
    val file = new File(source.toURI)
    if (!file.isFile) {
      throw new CommandException(s"Expected a packaged geomesa-gt-partitioning JAR at $source")
    }
    val version = WithClose(new JarFile(file)) { jar =>
      val descriptor = """META-INF/maven/org\.locationtech\.geomesa/geomesa-gt-partitioning_[^/]+/pom\.properties""".r
      jar.entries().asScala.map(_.getName).collect { case path @ descriptor() => path }.toList match {
        case path :: Nil =>
          val props = new Properties()
          WithClose(jar.getInputStream(jar.getJarEntry(path)))(props.load)
          Option(props.getProperty("version")).map(_.trim).filter(_.nonEmpty).getOrElse {
            throw new CommandException(s"Missing partitioning artifact version in $file!/$path")
          }
        case _ => throw new CommandException(s"Expected one geomesa-gt-partitioning Maven descriptor in $file")
      }
    }
    System.out.println(version)
  }

  @Parameters(commandDescription = "Print the version of the loaded GeoMesa partitioning JAR")
  class PartitionVersionParams
}
