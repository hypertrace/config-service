package org.hypertrace.notification.config.service;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;
import com.google.protobuf.Value;
import io.grpc.Channel;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.hypertrace.config.objectstore.ConfigObject;
import org.hypertrace.config.objectstore.IdentifiedObjectStore;
import org.hypertrace.config.proto.converter.ConfigProtoConverter;
import org.hypertrace.config.service.change.event.api.ConfigChangeEventGenerator;
import org.hypertrace.config.service.v1.ConfigServiceGrpc;
import org.hypertrace.core.grpcutils.client.RequestContextClientCallCredsProviderFactory;
import org.hypertrace.core.grpcutils.context.RequestContext;
import org.hypertrace.notification.config.service.v1.NotificationChannel;
import org.hypertrace.notification.config.service.v1.NotificationChannelDetails;
import org.hypertrace.notification.config.service.v1.NotificationChannelMetadata;

@Slf4j
public class NotificationChannelStore extends IdentifiedObjectStore<NotificationChannel> {

  private static final String NOTIFICATION_CONFIG_NAMESPACE = "notification-v1";
  private static final String NOTIFICATION_CHANNEL_CONFIG_RESOURCE_NAME =
      "notificationChannelConfig";

  public NotificationChannelStore(
      Channel channel, ConfigChangeEventGenerator configChangeEventGenerator) {
    super(
        ConfigServiceGrpc.newBlockingStub(channel)
            .withCallCredentials(
                RequestContextClientCallCredsProviderFactory.getClientCallCredsProvider().get()),
        NOTIFICATION_CONFIG_NAMESPACE,
        NOTIFICATION_CHANNEL_CONFIG_RESOURCE_NAME,
        configChangeEventGenerator);
  }

  /**
   * Returns every channel along with the audit metadata tracked by the generic config store. The
   * metadata is server-derived and is not part of the persisted channel config.
   */
  public List<NotificationChannelDetails> getAllChannelDetails(RequestContext requestContext) {
    return this.getAllObjects(requestContext).stream()
        .map(NotificationChannelStore::buildChannelDetails)
        .collect(Collectors.toUnmodifiableList());
  }

  /** Returns a single channel along with its audit metadata, if it exists. */
  public Optional<NotificationChannelDetails> getChannelDetails(
      RequestContext requestContext, String id) {
    return this.getObject(requestContext, id).map(NotificationChannelStore::buildChannelDetails);
  }

  static NotificationChannelDetails buildChannelDetails(
      ConfigObject<NotificationChannel> configObject) {
    return NotificationChannelDetails.newBuilder()
        .setNotificationChannel(configObject.getData())
        .setMetadata(buildMetadata(configObject))
        .build();
  }

  private static NotificationChannelMetadata buildMetadata(
      ConfigObject<NotificationChannel> configObject) {
    NotificationChannelMetadata.Builder builder = NotificationChannelMetadata.newBuilder();
    toTimestamp(configObject.getCreationTimestamp()).ifPresent(builder::setCreationTimestamp);
    toTimestamp(configObject.getLastUpdatedTimestamp()).ifPresent(builder::setLastUpdatedTimestamp);
    return builder.build();
  }

  /**
   * The store surfaces a missing timestamp as the epoch rather than null, so treat any non-positive
   * instant as absent and leave the corresponding field unset.
   */
  private static Optional<Timestamp> toTimestamp(Instant instant) {
    if (instant == null || instant.getEpochSecond() <= 0) {
      return Optional.empty();
    }
    return Optional.of(
        Timestamp.newBuilder()
            .setSeconds(instant.getEpochSecond())
            .setNanos(instant.getNano())
            .build());
  }

  @Override
  protected Optional<NotificationChannel> buildDataFromValue(Value value) {
    NotificationChannel.Builder builder = NotificationChannel.newBuilder();
    try {
      ConfigProtoConverter.mergeFromValue(value, builder);
      return Optional.of(builder.build());
    } catch (InvalidProtocolBufferException e) {
      log.error("Conversion failed. value {}", value, e);
      return Optional.empty();
    }
  }

  @SneakyThrows
  @Override
  protected Value buildValueFromData(NotificationChannel object) {
    return ConfigProtoConverter.convertToValue(object);
  }

  @Override
  protected String getContextFromData(NotificationChannel object) {
    return object.getId();
  }
}
