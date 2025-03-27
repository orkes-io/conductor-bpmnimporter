package io.orkes.conductor.model;

import java.nio.file.Path;

import org.springframework.core.io.Resource;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class DownloadDTO {

  private Resource resource;

  private String filename;

  private Path path;
}
